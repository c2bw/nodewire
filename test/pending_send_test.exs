defmodule NodeWire.PendingSendHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def authenticate(_, _, s), do: {:ok, "node-01", s}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message(message, conn, s) do
    send(s.test, {:got, conn.role, message})
    {:noreply, s}
  end

  def handle_sent(:crash, _, _), do: raise("secret exception")

  def handle_sent(tag, _, s) do
    # An answer sent too early would overtake this.
    Process.sleep(20)
    send(s.test, {:sent, tag})
    {:noreply, s}
  end

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}
end

defmodule NodeWire.PendingSendTest do
  use ExUnit.Case
  alias NodeWire.{Client, Connection, Server, TestTLS, TestTransport}

  @names [:job, :chunk, :metric]
  @files {:files, :unkeyed}
  @lost {:error, {:outcome_unknown, :connection_lost}}
  @write_failed {:error, {:outcome_unknown, :write_failed}}

  defp policy(next), do: %{incoming: @names, outgoing: @names, next: next}

  defp opts(port, extra) do
    Keyword.merge(
      [
        protocols: [NodeWire.OrderedProtocol],
        handler: NodeWire.PendingSendHandler,
        transport: {TestTransport, [host: "test", port: port, options: []]},
        phases: [initial: :ready, ready: :ready, states: %{ready: policy([])}]
      ],
      extra
    )
  end

  defp pair(extra \\ []) do
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts(0, extra))})
    port = Server.port(server)
    client = start_supervised!({Client, TestTLS.client_opts(self(), port, opts(port, extra))})
    assert_receive {:nodewire, :connected, conn, nil}, 2000
    eventually(fn -> Client.status(client).connection end)
    owner = Client.status(client).connection.owner
    %{client: client, owner: owner, client_conn: Client.status(client).connection, conn: conn}
  end

  # Returns once the message is waiting on its stalled lane.
  defp stalled_send(%{client: client, owner: owner}, message, opts \\ []) do
    queued = TestTransport.queued(owner, @files)
    task = Task.async(fn -> Client.send(client, message, opts) end)
    eventually(fn -> TestTransport.queued(owner, @files) == queued + 1 end)
    task
  end

  defp eventually(fun, attempts \\ 200) do
    cond do
      result = fun.() -> result
      attempts == 0 -> flunk("condition never met")
      true -> Process.sleep(10) && eventually(fun, attempts - 1)
    end
  end

  defp reason(client), do: eventually(fn -> Client.status(client).reason end)

  defp attach(event) do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach(
      id,
      [:node_wire, event],
      fn _, measurements, metadata, _ -> send(test, {event, measurements, metadata}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  test "a stalled lane doesn't block others" do
    attach(:socket_write)
    %{client: client, owner: owner} = pair = pair()
    TestTransport.stall(owner, @files)
    task = stalled_send(pair, {:chunk, 1})

    assert Client.send(client, {:job, 2}) == :ok
    assert_receive {:got, :server, {:job, 2}}, 1000
    assert_received {:socket_write, _, %{message_type: :job}}
    assert Task.yield(task, 100) == nil
    refute_received {:socket_write, _, _}

    TestTransport.resume(owner, @files)
    assert Task.await(task) == :ok
    assert_receive {:got, :server, {:chunk, 1}}, 1000
    assert_receive {:socket_write, %{duration: duration, bytes: bytes}, metadata}, 1000
    assert System.convert_time_unit(duration, :native, :millisecond) >= 100
    assert bytes > 0
    assert %{message_type: :chunk, order: :files} = metadata
  end

  test "handle_sent runs when its own message is written" do
    test = self()
    %{client: client, owner: owner} = pair = pair()
    TestTransport.stall(owner, @files)
    chunk = stalled_send(pair, {:chunk, 1}, on_sent: :chunk)
    assert Client.send(client, {:job, 2}, on_sent: :job) == :ok
    assert_received {:sent, :job}
    refute_received {:sent, :chunk}

    spawn_link(fn -> TestTransport.resume(owner, @files) && send(test, :resumed) end)
    assert Task.await(chunk) == :ok
    assert_received {:sent, :chunk}
    assert_receive :resumed
  end

  test "a caller timeout keeps the send and its queue slot" do
    %{client: client, owner: owner} = pair(limits: [max_pending_messages: 1])
    TestTransport.stall(owner, @files)

    assert Client.send(client, {:chunk, 1}, timeout_ms: 50) ==
             {:error, {:outcome_unknown, :timeout}}

    assert Client.send(client, {:job, 2}) == {:error, :busy}
    refute_received {:got, _, _}

    TestTransport.resume(owner, @files)
    assert_receive {:got, :server, {:chunk, 1}}, 1000
    eventually(fn -> Client.send(client, {:job, 3}) == :ok end)
    assert_receive {:got, :server, {:job, 3}}, 1000
    refute_receive {:got, _, _}, 50
  end

  test "a refused send releases its queue slot" do
    %{client: client} = pair(limits: [max_pending_messages: 1])

    for _ <- 1..3 do
      eventually(fn ->
        Client.send(client, {:job, 1}, key: "a") ==
          {:error, {:invalid_outbound, :key_not_supported}}
      end)
    end

    eventually(fn -> Client.send(client, {:job, 2}) == :ok end)
  end

  test "losing the connection answers waiting callers" do
    %{client: client, owner: owner, conn: conn} = pair = pair()
    TestTransport.stall(owner, @files)
    tasks = for n <- 1..2, do: stalled_send(pair, {:chunk, n})
    Process.exit(conn.owner, :kill)
    assert Task.await_many(tasks) == [@lost, @lost]
    assert reason(client) == :transport_closed
  end

  test "a graceful close answers waiting callers before it waits for the peer" do
    %{owner: owner, client_conn: conn} = pair = pair()
    TestTransport.stall(owner, @files)
    task = stalled_send(pair, {:chunk, 1})
    close = Task.async(fn -> Connection.close(conn, :normal) end)

    assert Task.yield(task, 500) == {:ok, @lost}
    assert Process.alive?(owner)
    assert Connection.send(conn, {:job, 2}, []) == {:error, :stale_connection}
    assert Task.await(close) == :ok
  end

  test "a failed write closes the connection" do
    %{client: client, owner: owner} = pair = pair()
    TestTransport.stall(owner, @files)
    task = stalled_send(pair, {:chunk, 1})
    TestTransport.fail(owner, @files)
    assert Task.await(task) == @write_failed
    assert reason(client) == :transport_closed
  end

  test "a failure reported with a closure is still told apart" do
    for before <- [[], [{:closed, :transport_closed}]] do
      %{client: client, owner: owner} = pair = pair()
      TestTransport.stall(owner, @files)
      tasks = for n <- 1..2, do: stalled_send(pair, {:chunk, n})
      TestTransport.fail(owner, @files, before)
      assert Task.await_many(tasks) == [@write_failed, @lost]
      assert reason(client) == :transport_closed
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  test "a crash in handle_sent is ambiguous" do
    %{client: client, owner: owner} = pair = pair()
    TestTransport.stall(owner, @files)
    task = stalled_send(pair, {:chunk, 1}, on_sent: :crash)
    TestTransport.resume(owner, @files)
    assert Task.await(task) == {:error, {:outcome_unknown, :post_send_failed}}
    assert reason(client) == :send_failed
  end

  test "a handler's stalled send doesn't hold up its later actions" do
    %{client: client, owner: owner, client_conn: conn} = pair()
    TestTransport.stall(owner, @files)

    actions = [{:send, {:chunk, 1}, tag: :chunk}, {:send, {:job, 2}, tag: :job}]
    :ok = Connection.notify(conn, {:actions, actions})
    assert_receive {:got, :server, {:job, 2}}, 1000
    assert_receive {:sent, :job}, 1000
    refute_received {:sent, :chunk}

    TestTransport.resume(owner, @files)
    assert_receive {:got, :server, {:chunk, 1}}, 1000
    assert_receive {:sent, :chunk}, 1000

    TestTransport.stall(owner, @files)
    :ok = Connection.notify(conn, {:actions, [{:send, {:chunk, 3}}]})
    eventually(fn -> TestTransport.queued(owner, @files) == 1 end)
    TestTransport.fail(owner, @files)
    assert reason(client) == :transport_closed
  end

  test "a waiting send's key and tag stay out of the session's status" do
    %{client: client, owner: owner} = pair()
    lane = {:files, {:key, "sensitive-key"}}
    TestTransport.stall(owner, lane)

    task =
      Task.async(fn ->
        Client.send(client, {:chunk, "secret"}, key: "sensitive-key", on_sent: "sensitive-tag")
      end)

    eventually(fn -> TestTransport.queued(owner, lane) == 1 end)
    status = inspect(:sys.get_status(owner), limit: :infinity, printable_limit: :infinity)
    assert status =~ "redacted"
    refute status =~ "sensitive"
    refute status =~ "secret"
    TestTransport.resume(owner, lane)
    assert Task.await(task) == :ok
  end

  test "ordering points and lanes follow the ready phase" do
    states = %{setup: policy([:ready]), ready: policy([:draining]), draining: policy([])}

    %{client: client, owner: owner, client_conn: conn} =
      pair(phases: [initial: :setup, ready: :ready, states: states])

    assert TestTransport.calls(owner) == []
    :ok = Connection.notify(conn, {:actions, [phase: :ready, phase: :draining]})

    eventually(fn ->
      TestTransport.calls(owner) ==
        [{:ordering_point, :enter}, :allow_lanes, {:ordering_point, :leave}]
    end)

    # Outside ready, the message goes on the default lane instead.
    TestTransport.stall(owner, @files)
    assert Client.send(client, {:chunk, 1}) == :ok
    assert_receive {:got, :server, {:chunk, 1}}, 1000
  end
end
