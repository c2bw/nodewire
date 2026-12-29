defmodule NodeWire.ObservedHandler do
  use NodeWire.Handler
  defdelegate init(args), to: NodeWire.TestHandler
  defdelegate authenticate(credentials, conn, state), to: NodeWire.TestHandler
  defdelegate handle_negotiated(conn, state), to: NodeWire.TestHandler
  defdelegate handle_message(message, conn, state), to: NodeWire.TestHandler
  def handle_info(:crash, _, _), do: raise("must-stay-private")
  def handle_info({:move_to, phase}, _, state), do: {:noreply, state, [{:phase, phase}]}
  defdelegate handle_info(message, conn, state), to: NodeWire.TestHandler

  def validate_message(:progress, _, _, _), do: {:error, :invalid_statistics}
  def validate_message(:result, _, _, _), do: {:error, %{secret: "must-stay-private"}}
  defdelegate validate_message(name, payload, conn, state), to: NodeWire.TestHandler
end

defmodule NodeWire.ObservabilityTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Connection, Server, TestTLS}

  setup do
    owner = self()
    id = {__MODULE__, make_ref()}

    events =
      Enum.map(
        [
          :callback,
          :socket_write,
          :message_received,
          :queue_wait,
          :admission_accepted,
          :admission_rejected
        ],
        &[:node_wire, &1]
      )

    :ok = :telemetry.attach_many(id, events, &__MODULE__.observe/4, owner)
    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  def observe(event, measurements, metadata, owner),
    do: send(owner, {:metric, event, measurements, metadata})

  defp pair(server_extra \\ [], client_extra \\ []) do
    server = start_supervised!({Server, TestTLS.server_opts(self(), server_extra)})

    client =
      start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), client_extra)})

    assert_receive {:bundle, client_conn}, 2000
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    {server, client, conn, client_conn}
  end

  test "notification timeout has an unknown outcome and queued work is delivered once" do
    {_server, _client, conn, _} = pair()
    :sys.suspend(conn.owner)
    on_exit(fn -> resume(conn.owner) end)

    assert {:error, {:outcome_unknown, :timeout}} =
             Connection.notify(conn, {:echo, :once}, timeout_ms: 20)

    :sys.resume(conn.owner)
    assert_receive {:echoed, :once, id}, 1000
    assert id == conn.id
    refute_receive {:echoed, :once, _}, 50
    assert :ok = Connection.notify(conn, {:echo, :still_connected})
    assert_receive {:echoed, :still_connected, _}
  end

  test "queued notifications and public sends share bounded admission" do
    {server, _, conn, _} = pair(limits: [max_pending_messages: 1])
    supervisor = start_supervised!({Task.Supervisor, name: nil})
    :sys.suspend(conn.owner)
    on_exit(fn -> resume(conn.owner) end)

    task =
      Task.Supervisor.async_nolink(supervisor, fn ->
        Connection.notify(conn, {:echo, :admitted})
      end)

    assert_receive {:metric, [:node_wire, :admission_accepted], %{pending_messages: 1},
                    %{connection_id: id}}

    assert id == conn.id
    assert {:error, :busy} = Server.send(server, "node-01", {:command, %{}})
    assert {:error, :busy} = Connection.notify(conn, {:echo, :rejected})
    :sys.resume(conn.owner)
    assert :ok = Task.await(task)
    assert_receive {:echoed, :admitted, _}
    refute_receive {:echoed, :rejected, _}, 50
    assert :ok = Server.send(server, "node-01", {:command, %{}})
    assert_receive {:result, %{}, _, _}
  end

  test "oversized requests are rejected before queuing while the owner is blocked" do
    {_server, _, conn, _} = pair(limits: [max_pending_bytes: 128])
    :sys.suspend(conn.owner)
    on_exit(fn -> resume(conn.owner) end)
    assert {:error, :busy} = Connection.notify(conn, {:echo, String.duplicate("x", 129)})
    :sys.resume(conn.owner)
    assert :ok = Connection.notify(conn, {:echo, :small})
    assert_receive {:echoed, :small, _}
  end

  test "lifecycle observers receive the readiness deadline reason once" do
    server = start_supervised!({Server, TestTLS.server_opts(self(), readiness_timeout_ms: 100)})

    start_supervised!(
      {Client,
       TestTLS.client_opts(self(), Server.port(server),
         handler_args: %{test: self(), hold_ready: true}
       )}
    )

    assert_receive {:nodewire, :connected, conn, nil}, 2000
    assert_receive {:nodewire, :disconnected, next, :readiness_timeout}, 2000
    assert next.id == conn.id
    refute_receive {:nodewire, :disconnected, _, _}, 50
    assert Server.connections(server) == []
  end

  test "validation failure stages and safe atom codes reach the lifecycle observer" do
    {server, _client, conn, _} = pair(handler: NodeWire.ObservedHandler)
    assert :ok = Server.send(server, "node-01", {:command, %{"token" => "must-stay-private"}})

    assert_receive {:nodewire, :disconnected, next,
                    %NodeWire.Error{stage: :validation, code: :invalid_statistics}},
                   1000

    assert next.id == conn.id
  end

  test "callback exceptions expose their stage without exception messages" do
    {_server, _, conn, _} = pair(handler: NodeWire.ObservedHandler)
    assert :ok = Connection.notify(conn, :crash)

    assert_receive {:nodewire, :disconnected, _,
                    %NodeWire.Error{stage: :callback, code: :handle_info} = error},
                   1000

    refute inspect(error) =~ "must-stay-private"
  end

  test "callback rejection data is sanitized before reaching observers" do
    {_server, _client, conn, client_conn} = pair(handler: NodeWire.ObservedHandler)
    assert :ok = Connection.send(client_conn, {:result, %{}}, [])

    assert_receive {:nodewire, :disconnected, next,
                    %NodeWire.Error{stage: :validation, code: :application_rejected} = error},
                   1000

    assert next.id == conn.id
    refute inspect(error) =~ "must-stay-private"
  end

  test "outbound packet rejection includes its stage and leaves the connection usable" do
    {server, _, _, _} = pair(limits: [max_packet_bytes: 1024])

    assert {:error, {:invalid_outbound, %NodeWire.Error{stage: :encode, code: :packet_too_large}}} =
             Server.send(server, "node-01", {:command, String.duplicate("x", 2048)})

    assert :ok = Server.send(server, "node-01", {:command, %{}})
    assert_receive {:result, %{}, _, _}
  end

  test "a graceful server shutdown preserves the remote close reason" do
    {server, client, conn, _} = pair()
    assert :ok = Server.disconnect(server, "node-01", :server_shutdown)
    assert_receive {:nodewire, :disconnected, next, :server_shutdown}
    assert next.id == conn.id
    eventually(fn -> Client.status(client).reason == :server_shutdown end)
  end

  test "each phase transition emits one phase_changed event" do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach(
      id,
      [:node_wire, :phase_changed],
      fn _, _, metadata, _ -> send(test, {:phase_changed, metadata.role, metadata.phase}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)

    phases =
      update_in(TestTLS.phases(:server)[:states], fn states ->
        states
        |> put_in([:ready, :next], [:draining])
        |> Map.put(:draining, %{incoming: [], outgoing: [], next: []})
      end)

    {_, _, conn, _} = pair(handler: NodeWire.ObservedHandler, phases: phases)
    assert_receive {:phase_changed, :server, :ready}
    refute_receive {:phase_changed, :server, _}, 50

    assert :ok = Connection.notify(conn, {:move_to, :draining})
    assert_receive {:phase_changed, :server, :draining}
    refute_receive {:phase_changed, :server, _}, 50
  end

  test "telemetry and snapshots name the transport" do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach_many(
      id,
      [[:node_wire, :ready], [:node_wire, :connection_refused]],
      fn [_, event], _, metadata, _ -> send(test, {event, metadata}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)

    {server, _, _, client_conn} = pair()
    name = TestTLS.name()
    assert {:ok, %{transport: ^name}} = Server.connection(server, "node-01")
    assert client_conn.transport == name
    assert_receive {:ready, %{role: :server, transport: ^name}}, 1000

    refused_handshake(name, Server.port(server))
    assert_receive {:connection_refused, %{transport: ^name}}, 1000
  end

  defp refused_handshake(:tls, port) do
    {:ok, socket} = :gen_tcp.connect(~c"localhost", port, [])
    :gen_tcp.send(socket, "GET / HTTP/1.1\r\n\r\n")
  end

  defp refused_handshake(:quic, port),
    do: {:error, _} = Quicx.connect("localhost", port, verify: :none, alpn: ["other"])

  test "telemetry includes message bytes, callback and write durations without payloads" do
    {server, _, conn, _} = pair()
    assert :ok = Server.send(server, "node-01", {:command, %{"token" => "must-stay-private"}})
    assert_receive {:result, _, _, _}

    assert_receive {:metric, [:node_wire, :socket_write], %{duration: duration, bytes: bytes},
                    %{message_type: :command}}

    assert is_integer(duration) and duration >= 0
    assert bytes > 0

    assert_receive {:metric, [:node_wire, :message_received], %{bytes: bytes},
                    %{message_type: :result}}

    assert bytes > 0

    assert_receive {:metric, [:node_wire, :callback], %{duration: duration, queue_depth: depth},
                    %{callback: :handle_message, message_type: :result} = metadata}

    assert duration >= 0 and depth >= 0
    assert metadata.connection_id == conn.id
    refute inspect(metadata) =~ "must-stay-private"
  end

  defp eventually(fun, attempts \\ 100)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, attempts) do
    if fun.(),
      do: :ok,
      else:
        (receive do
         after
           10 -> eventually(fun, attempts - 1)
         end)
  end

  defp resume(pid) do
    :sys.resume(pid)
  catch
    :exit, _ -> :ok
  end
end
