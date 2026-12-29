defmodule NodeWire.SessionTransportHandler do
  use NodeWire.Handler
  defdelegate init(args), to: NodeWire.TestHandler
  defdelegate authenticate(credentials, conn, state), to: NodeWire.TestHandler
  defdelegate handle_negotiated(conn, state), to: NodeWire.TestHandler
  defdelegate validate_message(name, payload, conn, state), to: NodeWire.TestHandler
  defdelegate handle_message(message, conn, state), to: NodeWire.TestHandler
  def handle_info({:actions, actions}, _, state), do: {:noreply, state, actions}
  defdelegate handle_info(message, conn, state), to: NodeWire.TestHandler
end

defmodule NodeWire.SessionTransportTest do
  use ExUnit.Case
  alias NodeWire.{Client, Connection, RecordingTransport, Server, TestTLS}

  defp server(extra \\ [], args \\ %{}) do
    transport = {RecordingTransport, [port: 0, options: TestTLS.server_options()]}

    opts = [
      transport: transport,
      handler: NodeWire.SessionTransportHandler,
      handler_args: Map.merge(%{test: self()}, args)
    ]

    start_supervised!({Server, TestTLS.server_opts(self(), opts ++ extra)})
  end

  defp client(server, args \\ %{}, extra \\ []) do
    port = Server.port(server)

    transport =
      {RecordingTransport, [host: "localhost", port: port, options: TestTLS.client_options()]}

    opts = [transport: transport, handler_args: Map.merge(%{test: self()}, args)]

    start_supervised!({Client, TestTLS.client_opts(self(), port, opts ++ extra)},
      id: make_ref()
    )
  end

  defp ready do
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    conn
  end

  defp reason(client, attempts \\ 200) do
    case Client.status(client).reason do
      nil when attempts > 0 ->
        Process.sleep(10)
        reason(client, attempts - 1)

      reason ->
        reason
    end
  end

  test "another transport is named by its module" do
    client(server())
    assert ready().transport == RecordingTransport
  end

  test "ordering points follow the ready phase and lanes are allowed once" do
    phases =
      update_in(TestTLS.phases(:server)[:states], fn states ->
        states
        |> put_in([:ready, :next], [:draining])
        |> Map.put(:draining, %{incoming: [], outgoing: [], next: [:ready]})
      end)

    client(server(phases: phases))
    conn = ready()
    :ok = Connection.notify(conn, {:actions, [phase: :draining, phase: :ready]})
    ready()

    assert for(_ <- 1..4, do: server_call()) == [
             {:ordering_point, :enter},
             :allow_lanes,
             {:ordering_point, :leave},
             {:ordering_point, :enter}
           ]

    refute_receive {:transport, :server, _}, 50
    assert_receive {:transport, :client, {:ordering_point, :enter}}
    assert_receive {:transport, :client, :allow_lanes}
  end

  test "an endpoint that starts ready is at its ordering point at once" do
    names = Map.keys(NodeWire.TestProtocol.message_types())

    phases = [
      initial: :ready,
      ready: :ready,
      states: %{ready: %{incoming: names, outgoing: names, next: []}}
    ]

    client(server(phases: phases), %{hold_ready: true}, phases: phases)
    ready()

    for role <- [:server, :client] do
      assert_receive {:transport, ^role, {:ordering_point, :enter}}, 1000
      assert_receive {:transport, ^role, :allow_lanes}, 1000
    end
  end

  test "a graceful close releases the identity before the last frame" do
    server = server([], %{hold_close: true})
    client = client(server)
    ready()
    task = Task.async(fn -> Server.disconnect(server, "node-01", :server_shutdown) end)

    assert_receive {:transport, :server, {:close, frame, 1000, owner}}, 1000
    assert frame == {:ok, :close, %{"reason" => "server_shutdown"}}
    assert Server.connections(server) == []
    send(owner, :continue)

    assert :ok = Task.await(task)
    assert reason(client) == :server_shutdown
    refute_receive {:transport, :server, {:close, _, _, _}}, 50
  end

  test "a close action passes its frame to the transport" do
    client = client(server())
    :ok = Connection.notify(ready(), {:actions, [close: :normal]})

    assert_receive {:transport, :server, {:close, {:ok, :close, %{"reason" => "normal"}}, _, _}},
                   1000

    assert reason(client) == :normal
  end

  test "a lost connection is closed without a last frame" do
    client = client(server())
    ready()
    Client.disconnect(client)
    assert_receive {:transport, :server, {:close, nil, 1000, _}}, 1000
  end

  test "a rejection is the last frame" do
    client = client(server(), %{token: "wrong"})

    assert_receive {:transport, :server, {:close, frame, 1000, _}}, 2000
    assert frame == {:ok, :reject, %{"code" => "authentication_failed"}}
    assert reason(client) == :authentication_failed
  end

  test "a full server's rejection is the last frame" do
    server = server(limits: [max_connections: 1])
    client(server)
    ready()
    client(server)

    assert_receive {:transport, :server, {:close, frame, 1000, _}}, 2000
    assert frame == {:ok, :reject, %{"code" => "server_busy"}}
    # The client may not see it: closing with its HELLO unread can reset the connection.
  end

  test "a HELLO that can't be sent keeps its reason" do
    server = server()

    for {error, reason} <- [
          timeout: :handshake_timeout,
          closed: :transport_closed,
          recv_failed: :invalid_handshake
        ],
        do: assert(reason(client(server, %{send_error: error})) == reason)
  end

  test "messages from an old connection are dropped" do
    client(server())
    conn = ready()
    for message <- [{:ssl, :old, "frame"}, {:ssl_closed, :old}], do: send(conn.owner, message)
    assert :ok = Connection.notify(conn, {:echo, :still_live})
    assert_receive {:echoed, :still_live, _}, 1000
  end

  test "a crash in the handshake worker closes the socket" do
    server = server([], %{crash_handshake: true})
    {:ok, socket} = :gen_tcp.connect(~c"localhost", Server.port(server), active: false)
    assert closed?(socket)
    assert_receive {:transport, :server, :discard}
    refute_receive {:transport, :server, _}, 50
  end

  test "a failed handshake is reported, then closed once" do
    attach_refused()
    server = server()
    {:ok, socket} = :gen_tcp.connect(~c"localhost", Server.port(server), active: false)
    :gen_tcp.send(socket, "GET / HTTP/1.1\r\n\r\n")

    assert_receive {:transport, :server, {:close, nil, 0, _}}, 1000
    assert_received {:refused, :tls_handshake_failed}
    :gen_tcp.close(socket)
    refute_receive {:transport, :server, _}, 50
  end

  test "a refused connection is reported and accepting continues" do
    attach_refused()
    client(server([], %{first_accept: {:refused, :bad_peer}}))
    ready()
    assert_received {:refused, :bad_peer}
  end

  defp attach_refused do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach(
      id,
      [:node_wire, :connection_refused],
      fn _, _, metadata, _ -> send(test, {:refused, metadata.reason}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp server_call do
    assert_receive {:transport, :server, call}, 1000
    call
  end

  # A TLS alert may come before the close.
  defp closed?(socket) do
    case :gen_tcp.recv(socket, 0, 1000) do
      {:ok, _} -> closed?(socket)
      {:error, reason} -> reason == :closed
    end
  end
end
