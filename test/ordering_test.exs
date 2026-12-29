defmodule NodeWire.OrderingHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def authenticate(_, _, s), do: {:ok, "node-01", s}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message(message, conn, s) do
    send(s.test, {:got, conn.role, message})
    {:noreply, s}
  end

  def handle_sent(tag, _, s) do
    send(s.test, {:sent, tag})
    {:noreply, s}
  end

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}
end

defmodule NodeWire.OrderingTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Connection, Error, RecordingTransport, Server, TestTLS}

  @names [:job, :chunk, :metric]
  @key "sensitive-ordering-key"

  defp phases(initial) do
    policy = %{incoming: @names, outgoing: @names, next: []}
    states = %{ready: policy}

    states =
      if initial == :ready,
        do: states,
        else: Map.put(states, initial, %{policy | next: [:ready]})

    [initial: initial, ready: :ready, states: states]
  end

  defp opts(initial, args \\ %{}) do
    [
      protocols: [NodeWire.OrderedProtocol],
      handler: NodeWire.OrderingHandler,
      handler_args: Map.merge(%{test: self()}, args),
      phases: phases(initial)
    ]
  end

  defp pair do
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts(:ready))})

    client =
      start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts(:ready))})

    assert_receive {:nodewire, :ready, conn, nil}, 2000
    %{client: client, conn: conn, client_conn: ready(client)}
  end

  defp ready(client) do
    case Client.status(client).connection do
      %{phase: :ready} = conn ->
        conn

      _ ->
        Process.sleep(5)
        ready(client)
    end
  end

  defp attach(events) do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach_many(
      id,
      Enum.map(events, &[:node_wire, &1]),
      fn [_, event], _, metadata, _ -> send(test, {:event, event, metadata}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  test "declarations and keys choose a lane" do
    lane = &NodeWire.Protocol.lane(NodeWire.OrderedProtocol, &1, &2)
    assert lane.(:job, []) == {:ok, :default}
    assert lane.(:chunk, []) == {:ok, {:files, :unkeyed}}
    assert lane.(:chunk, key: "a") == {:ok, {:files, {:key, "a"}}}
    assert lane.(:chunk, key: nil) == {:ok, {:files, :unkeyed}}
    assert lane.(:metric, []) == {:ok, :none}
    assert lane.(:job, key: nil) == {:ok, :default}
    assert lane.(:job, key: "a") == {:error, :key_not_supported}
    assert lane.(:metric, key: "a") == {:error, :key_not_supported}
    assert lane.(:missing, key: "a") == {:ok, :default}
  end

  test "a key on an ungrouped message is refused and keeps the connection" do
    %{client: client, client_conn: conn} = pair()

    assert Client.send(client, {:job, 1}, key: "a") ==
             {:error, {:invalid_outbound, :key_not_supported}}

    assert Client.send(client, {:job, 2}) == :ok
    assert_receive {:got, :server, {:job, 2}}, 1000
    refute_received {:got, :server, {:job, 1}}
    assert Client.status(client).connection.id == conn.id
  end

  test "a send ignores options that aren't pairs" do
    %{client: client, client_conn: conn} = pair()
    assert Client.send(client, {:job, 1}, [:foo]) == :ok
    assert Client.send(client, {:chunk, 2}, [:foo, {:key, "a"}, {:on_sent, :t}]) == :ok
    assert_receive {:got, :server, {:job, 1}}, 1000
    assert_receive {:got, :server, {:chunk, 2}}, 1000
    assert_received {:sent, :t}
    assert Client.status(client).connection.id == conn.id
  end

  test "handler actions accept a key and a tag together" do
    %{conn: conn} = pair()

    for {opts, n} <- Enum.with_index([[key: "a", tag: :t], [tag: :u, key: "a"]]) do
      :ok = Connection.notify(conn, {:actions, [{:send, {:chunk, n}, opts}]})
      assert_receive {:got, :client, {:chunk, ^n}}, 1000
      assert_receive {:sent, tag}, 1000
      assert tag == opts[:tag]
    end
  end

  test "handler actions reject other options" do
    for opts <- [[on_sent: :t], [key: "a", other: 1], [tag: 1, tag: 2], [:tag], :tag] do
      %{conn: conn} = pair()
      :ok = Connection.notify(conn, {:actions, [{:send, {:chunk, 1}, opts}]})

      assert_receive {:nodewire, :disconnected, %{id: id}, :invalid_actions}, 1000
      assert id == conn.id
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  test "a handler key on an ungrouped message closes the connection without naming the key" do
    attach([:connection_closed])
    %{conn: conn} = pair()
    :ok = Connection.notify(conn, {:actions, [{:send, {:job, 1}, key: @key}]})

    assert_receive {:nodewire, :disconnected, _, %Error{code: :key_not_supported} = error}, 1000
    assert error.stage == :outgoing_validation
    assert_receive {:event, :connection_closed, metadata}, 1000
    refute inspect({error, metadata}) =~ @key
  end

  test "a session's crash report omits the message being handled" do
    send = {:send, {:chunk, "payload"}, key: @key}
    status = %{state: %{}, message: send, reason: :boom, log: [send]}
    formatted = NodeWire.Session.format_status(status)

    assert formatted == %{state: :redacted, message: :redacted, reason: :boom, log: :redacted}
  end

  test "message telemetry has the order but not the key" do
    attach([:socket_write, :send_accepted, :message_received])
    %{client: client} = pair()

    for {name, order, send_opts} <- [
          {:chunk, :files, [key: @key]},
          {:job, :default, []},
          {:metric, :none, []}
        ] do
      assert Client.send(client, {name, 1}, send_opts) == :ok

      for event <- [:socket_write, :send_accepted, :message_received] do
        assert_receive {:event, ^event, %{message_type: ^name} = metadata}, 1000
        assert metadata.order == order
        refute inspect(metadata) =~ @key
      end
    end
  end

  @tag :tls_only
  test "the transport gets the lane only in the ready phase" do
    transport = {RecordingTransport, [port: 0, options: TestTLS.server_options()]}

    server_opts =
      opts(:starting, %{report_lanes: true}) ++ [transport: transport]

    server = start_supervised!({Server, TestTLS.server_opts(self(), server_opts)})

    start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts(:ready))})

    assert_receive {:nodewire, :connected, conn, nil}, 2000

    sends = [
      {:send, {:chunk, 1}, key: "a"},
      {:send, {:metric, 2}},
      {:phase, :ready},
      {:send, {:chunk, 3}, key: "a"},
      {:send, {:metric, 4}}
    ]

    :ok = Connection.notify(conn, {:actions, sends})

    lanes =
      for _ <- 1..4 do
        assert_receive {:transport, :server, {:send_message, lane}}, 1000
        lane
      end

    assert lanes == [:default, :default, {:files, {:key, "a"}}, :none]
  end
end
