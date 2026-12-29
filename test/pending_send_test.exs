defmodule NodeWire.PendingSendHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def authenticate(_, _, s), do: {:ok, "node-01", s}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message({:job, :crash}, _, _), do: raise("secret exception")

  def handle_message({:job, {:actions, actions}}, _, s), do: {:noreply, s, actions}
  def handle_message({:job, {:chunks, _, _} = chunks}, conn, s), do: handle_info(chunks, conn, s)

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

  def handle_phase_change(_, :crash, _, _), do: raise("secret exception")
  def handle_phase_change(_, _, _, s), do: {:noreply, s}

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}

  # One message for each key.
  def handle_info({:chunks, keys, bytes}, _, s) do
    payload = String.duplicate("x", bytes)
    {:noreply, s, for(key <- keys, do: {:send, {:chunk, payload}, key: key})}
  end

  def handle_info(message, _, s) do
    send(s.test, {:info, message})
    {:noreply, s}
  end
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

  defp pair(extra \\ [], client_extra \\ []) do
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts(0, extra))})
    port = Server.port(server)

    client =
      start_supervised!(
        {Client, TestTLS.client_opts(self(), port, opts(port, extra ++ client_extra))}
      )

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

  defp chunks(range), do: for(n <- range, do: {:send, {:chunk, n}})

  # Returns once a handler's sends are waiting for their lane to drain.
  defp blocked(%{owner: owner, client_conn: conn}, actions, queued) do
    TestTransport.stall(owner, @files)
    :ok = Connection.notify(conn, {:actions, actions})
    eventually(fn -> TestTransport.queued(owner, @files) == queued end)
  end

  defp frame(message), do: elem(NodeWire.OrderedProtocol.encode(message), 1)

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

  test "a failure reported with a frame that crashes the handler is still told apart" do
    %{client: client, owner: owner} = pair = pair()
    TestTransport.stall(owner, @files)
    tasks = for n <- 1..2, do: stalled_send(pair, {:chunk, n})
    TestTransport.fail(owner, @files, [{:frame, frame({:job, :crash})}])
    assert Task.await_many(tasks) == [@write_failed, @lost]
    assert %NodeWire.Error{stage: :callback, code: :handle_message} = reason(client)
  end

  test "an empty tuple reaches the handler" do
    %{client_conn: conn} = pair()
    send(conn.owner, {})
    assert_receive {:info, {}}, 1000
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

  test "a stalled lane refuses callers at its own limit" do
    %{client: client, owner: owner} = pair = pair(limits: [max_lane_pending_messages: 1])
    TestTransport.stall(owner, @files)
    task = stalled_send(pair, {:chunk, 1})
    assert Client.send(client, {:chunk, 2}) == {:error, :busy}
    assert Client.send(client, {:chunk, 3}, key: "other") == :ok
    assert Client.send(client, {:job, 4}) == :ok
    TestTransport.resume(owner, @files)
    assert Task.await(task) == :ok
    eventually(fn -> Client.send(client, {:chunk, 5}) == :ok end)
  end

  test "handler sends stop at the lane limit" do
    %{owner: owner, client_conn: conn} = pair = pair(limits: [max_lane_pending_messages: 2])
    blocked(pair, chunks(1..5), 3)
    notify = Task.async(fn -> Connection.notify(conn, :later) end)
    refute_receive {:info, :later}, 100
    assert TestTransport.queued(owner, @files) == 3

    TestTransport.resume(owner, @files)
    for n <- 1..5, do: assert_receive({:got, :server, {:chunk, ^n}}, 1000)
    assert_receive {:info, :later}, 1000
    assert Task.await(notify) == :ok
  end

  test "handler sends stop at the lane's byte limit" do
    limits = [max_lane_pending_bytes: 1500]
    %{owner: owner} = pair = pair(limits: limits)
    payload = String.duplicate("x", 1000)
    blocked(pair, for(_ <- 1..3, do: {:send, {:chunk, payload}}), 2)
    Process.sleep(50)
    assert TestTransport.queued(owner, @files) == 2
    TestTransport.resume(owner, @files)
    for _ <- 1..3, do: assert_receive({:got, :server, {:chunk, ^payload}}, 1000)
  end

  test "a handler using many keys stops at the connection's totals" do
    for limits <- [[max_pending_messages: 3], [max_pending_bytes: 3500]] do
      %{owner: owner, client_conn: conn} = pair = pair(limits: limits)
      lanes = for key <- 1..6, do: {:files, {:key, key}}
      for lane <- [@files | lanes], do: TestTransport.stall(owner, lane)
      sent = fn -> Enum.sum_by(lanes, &TestTransport.queued(owner, &1)) end

      # A caller's send only counts in admission.
      task = stalled_send(pair, {:chunk, 0})
      :ok = Connection.notify(conn, {:chunks, 1..6, 1000})
      notify = Task.async(fn -> Connection.notify(conn, :later) end)
      eventually(fn -> sent.() == 4 end)
      refute_receive {:info, :later}, 100
      assert sent.() == 4

      # Any lane makes room, and one that was used last is no different.
      for key <- [2, 4] do
        TestTransport.resume(owner, {:files, {:key, key}})
        assert_receive {:got, :server, {:chunk, _}}, 1000
        eventually(fn -> sent.() == 4 end)
      end

      refute_receive {:info, :later}, 100
      TestTransport.resume(owner, {:files, {:key, 6}})
      assert_receive {:info, :later}, 1000
      assert Task.await(notify) == :ok

      TestTransport.resume(owner, @files)
      assert Task.await(task) == :ok
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  test "a handler using many keys is held on QUIC until the stalled connection closes" do
    attach(:send_attempted)

    for {limits, bytes} <- [
          {[max_pending_messages: 4], 10},
          {[max_pending_bytes: 4_000_000], 1_000_000}
        ] do
      extra = [limits: limits, send_timeout_ms: 500]
      files = [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
      transport = {:quic, [port: 0, options: files]}
      server_opts = opts(0, [transport: transport] ++ extra)
      server = start_supervised!({Server, TestTLS.server_opts(self(), server_opts)})

      {proxy, port} = NodeWire.TestUdpProxy.start(Server.port(server))
      options = [cacertfile: "test/fixtures/ca.pem"]
      transport = {:quic, [host: "localhost", port: port, options: options]}
      client_opts = opts(port, [transport: transport] ++ extra)
      client = start_supervised!({Client, TestTLS.client_opts(self(), port, client_opts)})
      conn = eventually(fn -> Client.status(client).connection end)

      :ok = NodeWire.TestUdpProxy.block(proxy)
      attempts()
      started = System.monotonic_time(:millisecond)
      :ok = Connection.notify(conn, {:chunks, 1..48, bytes})
      later = Task.async(fn -> Connection.notify(conn, :later) end)

      assert reason(client) == :transport_closed
      assert System.monotonic_time(:millisecond) - started >= 450
      # Lanes that quicx took the data of, and then no more than the total allows.
      assert attempts() in 5..30
      refute_received {:info, :later}
      Task.await(later)
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  defp attempts(count \\ 0) do
    receive do
      {:send_attempted, _, %{role: :client}} -> attempts(count + 1)
    after
      0 -> count
    end
  end

  test "only the full lane's own handler sends are waited for" do
    %{owner: owner, client_conn: conn} = pair = pair(limits: [max_lane_pending_messages: 1])
    TestTransport.stall(owner, @files)
    task = stalled_send(pair, {:chunk, 1})
    actions = chunks(2..2) ++ [{:send, {:job, 3}}, {:send, {:job, 4}}]
    :ok = Connection.notify(conn, {:actions, actions})
    assert_receive {:got, :server, {:job, 4}}, 1000
    TestTransport.resume(owner, @files)
    assert Task.await(task) == :ok
  end

  test "frames that arrive while a handler waits are handled afterwards, in order" do
    %{owner: owner, conn: server_conn} = pair = pair(limits: [max_lane_pending_messages: 1])
    blocked(pair, chunks(1..3) ++ [{:send, {:job, 4}}], 2)

    # The first replies when handled, so its sends must follow the waiting callback's.
    reply = {:job, {:actions, [{:send, {:job, 5}}]}}
    TestTransport.report(owner, [{:frame, frame(reply)}, {:frame, frame({:job, 6})}])
    assert Connection.send(server_conn, {:job, 7}, []) == :ok
    refute_receive {:got, _, _}, 100

    TestTransport.resume(owner, @files)

    for expected <- [4, 5] do
      assert_receive {:got, :server, {:job, n}}, 1000
      assert n == expected
    end

    for expected <- [6, 7] do
      assert_receive {:got, :client, {:job, n}}, 1000
      assert n == expected
    end
  end

  test "losing the connection or a write ends a handler's wait" do
    for lose <- [
          fn pair -> Process.exit(pair.conn.owner, :kill) end,
          fn pair -> TestTransport.fail(pair.owner, @files) end
        ] do
      %{client: client} = pair = pair(limits: [max_lane_pending_messages: 1])
      blocked(pair, chunks(1..3), 2)
      lose.(pair)
      assert reason(client) == :transport_closed
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  test "a CLOSE held during a handler's wait still gives the reason" do
    client_extra = [
      reconnect: [enabled: true, initial_interval_ms: 10, interval_ms: 20],
      reconnect_policy: %{server_shutdown: :permanent}
    ]

    %{client: client, owner: owner} =
      pair = pair([limits: [max_lane_pending_messages: 1]], client_extra)

    blocked(pair, chunks(1..3), 2)
    close = NodeWire.Control.encode(:close, %{"reason" => "server_shutdown"})
    TestTransport.report(owner, [{:frame, frame({:job, 4})}, {:frame, "junk"}, {:frame, close}])
    TestTransport.report(owner, [{:closed, :transport_closed}])

    assert reason(client) == :server_shutdown
    refute_receive {:nodewire, :connected, _, _}, 200
    assert %{state: :disconnected, reason: :server_shutdown} = Client.status(client)
    refute_received {:got, :client, _}
  end

  test "a held frame that isn't a valid CLOSE gives no reason" do
    # The limit is smaller than a CLOSE with its padding.
    limits = [max_lane_pending_messages: 1, max_control_packet_bytes: 64]
    body = ~s({"reason":"server_shutdown"})

    for invalid <- [
          "junk",
          NodeWire.Wire.encode(1, 5, "{"),
          NodeWire.Wire.encode(1, 5, ~s({"reason":"unknown"})),
          NodeWire.Wire.encode(1, 5, body <> String.duplicate(" ", 64)),
          NodeWire.Wire.encode(1, 3, ~s({"code":"server_busy"})),
          NodeWire.Control.encode(:heartbeat, nil)
        ] do
      %{client: client, owner: owner} = pair = pair(limits: limits)
      blocked(pair, chunks(1..3), 2)
      TestTransport.report(owner, [{:frame, invalid}, {:closed, :transport_closed}])
      assert reason(client) == :transport_closed
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  test "a crash after a handler's wait keeps what the wait learned" do
    states = %{ready: policy([:crash]), crash: policy([])}

    %{client: client, owner: owner, client_conn: conn} =
      pair =
      pair(
        limits: [max_lane_pending_messages: 2],
        phases: [initial: :ready, ready: :ready, states: states]
      )

    TestTransport.stall(owner, @files)

    # A plain call, unlike GenServer.call, shows every reply.
    {:ok, token, _} = NodeWire.Admission.checkout(conn.admission, @files, 1)
    tag = make_ref()
    request = {:admitted, token, System.monotonic_time(), {:send, {:chunk, 1}, []}}
    send(owner, {:"$gen_call", {self(), tag}, request})
    eventually(fn -> TestTransport.queued(owner, @files) == 1 end)
    task = stalled_send(pair, {:chunk, 2})

    :ok = Connection.notify(conn, {:actions, chunks(3..5) ++ [phase: :crash]})
    eventually(fn -> TestTransport.queued(owner, @files) == 5 end)
    [first, second, third | _] = TestTransport.refs(owner, @files)
    TestTransport.report(owner, [{:sent, first}, {:sent, third}, {:send_failed, second}])

    assert Task.await(task) == @write_failed
    assert %NodeWire.Error{stage: :callback, code: :handle_phase_change} = reason(client)
    assert_received {^tag, :ok}
    refute_receive {^tag, _}, 50
  end

  test "a handler doesn't wait past events reported along with its message" do
    %{client: client, owner: owner} = pair(limits: [max_lane_pending_messages: 1])
    TestTransport.stall(owner, @files)
    message = {:job, {:actions, chunks(1..3)}}
    TestTransport.report(owner, [{:frame, frame(message)}, {:closed, :transport_closed}])
    assert reason(client) == :transport_closed
  end

  # The client expects heartbeats, but the server sends none.
  defp expecting_heartbeats(timeout \\ 300) do
    attach(:heartbeat_timeout)
    heartbeat = [heartbeat: [send_interval_ms: nil, receive_timeout_ms: timeout]]
    %{owner: owner} = pair = pair([limits: [max_lane_pending_messages: 1]], heartbeat)
    TestTransport.stall(owner, @files)
    pair
  end

  defp heartbeat, do: {:frame, NodeWire.Control.encode(:heartbeat, nil)}

  # The heartbeat counts from now, and nothing follows it.
  defp assert_heard do
    refute_receive {:heartbeat_timeout, _, _}, 200
    assert_receive {:heartbeat_timeout, _, _}, 1000
  end

  test "a heartbeat held during a handler's wait counts when the wait ends" do
    %{owner: owner} = pair = expecting_heartbeats()
    blocked(pair, chunks(1..3), 2)
    TestTransport.post(owner, {:late, [heartbeat()]})
    Process.sleep(400)
    TestTransport.post(owner, {:resume, @files})
    assert_heard()
  end

  test "a heartbeat counts if another handler's wait takes it out of the mailbox" do
    %{owner: owner} = expecting_heartbeats()
    :sys.suspend(owner)
    Process.sleep(400)
    TestTransport.post(owner, {:report, [{:frame, frame({:job, {:actions, chunks(1..3)}})}]})
    TestTransport.post(owner, {:late, [heartbeat()]})
    :sys.resume(owner)
    # Long enough for the first check to be queued during the wait
    Process.sleep(50)
    TestTransport.post(owner, {:resume, @files})
    assert_heard()
  end

  test "a silent peer is noticed as soon as a handler's wait ends" do
    %{client: client, owner: owner} = pair = expecting_heartbeats(1500)
    blocked(pair, chunks(1..3), 2)
    Process.sleep(1600)
    refute_received {:heartbeat_timeout, _, _}
    TestTransport.post(owner, {:resume, @files})
    # Sooner than another receive timeout
    assert_receive {:heartbeat_timeout, _, _}, 1200
    assert reason(client) == :heartbeat_timeout
  end

  test "a busy session still notices a silent peer" do
    %{client: client, client_conn: conn} = expecting_heartbeats()

    for _ <- 1..8 do
      spawn_link(fn ->
        Stream.repeatedly(fn -> Connection.notify(conn, {:actions, []}) end)
        |> Enum.find(&(&1 != :ok))
      end)
    end

    assert_receive {:heartbeat_timeout, _, _}, 1000
    assert reason(client) == :heartbeat_timeout
  end

  test "heartbeats that arrive while a handler waits count on QUIC" do
    files = [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
    transport = {:quic, [port: 0, options: files]}
    heartbeat = [send_interval_ms: nil, receive_timeout_ms: 1000]
    extra = [transport: transport, heartbeat: heartbeat, limits: [max_pending_bytes: 1_000_000]]
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts(0, extra))})

    link = [bytes_per_second: 4_000_000]
    {_, port} = NodeWire.TestUdpProxy.start(Server.port(server), link)
    options = [cacertfile: "test/fixtures/ca.pem"]
    transport = {:quic, [host: "localhost", port: port, options: options]}
    extra = [transport: transport, heartbeat: [send_interval_ms: 200]]
    client = start_supervised!({Client, TestTLS.client_opts(self(), port, opts(port, extra))})
    eventually(fn -> Client.status(client).connection end)

    assert Client.send(client, {:job, 1}) == :ok
    started = System.monotonic_time(:millisecond)
    assert Client.send(client, {:job, {:chunks, [1, 1, 1], 3_000_000}}) == :ok
    # Anything sent to the server now would be handled first, along with the heartbeat.
    for _ <- 1..3, do: assert_receive({:got, :client, {:chunk, _}}, 10_000)
    assert System.monotonic_time(:millisecond) - started > 1500
    refute_receive {:nodewire, :disconnected, _, _}, 1200
    assert Client.send(client, {:job, 2}) == :ok
    assert_receive {:got, :server, {:job, 2}}, 1000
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
