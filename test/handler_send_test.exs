defmodule NodeWire.SendingHandler do
  use NodeWire.Handler
  defdelegate init(args), to: NodeWire.TestHandler
  defdelegate authenticate(credentials, conn, state), to: NodeWire.TestHandler
  defdelegate handshake_data(conn, state), to: NodeWire.TestHandler
  defdelegate handle_negotiated(conn, state), to: NodeWire.TestHandler
  defdelegate handle_message(message, conn, state), to: NodeWire.TestHandler
  def validate_message(_, "reject", _, _), do: {:error, %{private: true}}
  def validate_message(_, payload, _, _), do: {:ok, payload}
  defdelegate handle_sent(tag, conn, state), to: NodeWire.TestHandler
  def validate_outgoing(_, :invalid, _, _), do: {:error, :rejected_payload}
  def validate_outgoing(_, payload, _, _), do: {:ok, payload}
  def handle_info({:actions, actions}, _, state), do: {:noreply, state, actions}
end

defmodule NodeWire.HandlerSendTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Connection, Error, Server, TestStallingProxy, TestTLS, TestUdpProxy}

  @bytes 15_000_000

  setup do
    test = self()
    id = {__MODULE__, make_ref()}

    events =
      for e <- [:frame_rejected, :connection_closed, :reconnect_scheduled], do: [:node_wire, e]

    :ok =
      :telemetry.attach_many(
        id,
        events,
        fn [_, event], _, metadata, _ -> send(test, {event, metadata.role, metadata.reason}) end,
        nil
      )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp pair(extra, client_extra \\ []) do
    opts = [handler: NodeWire.SendingHandler] ++ extra
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts)})
    {proxy, port} = start_proxy(TestTLS.name(), Server.port(server))

    client =
      start_supervised!({Client, TestTLS.client_opts(self(), port, client_extra ++ opts)})

    assert_receive {:nodewire, :ready, conn, nil}, 2000
    %{client: client, conn: conn, client_conn: ready(client), proxy: proxy}
  end

  defp start_proxy(:tls, port), do: TestStallingProxy.start(port)
  defp start_proxy(:quic, port), do: TestUdpProxy.start(port)

  defp stall(:tls, proxy), do: TestStallingProxy.stall(proxy, 1500)
  defp stall(:quic, proxy), do: TestUdpProxy.block(proxy)

  defp ready(client) do
    case Client.status(client).connection do
      %{phase: :ready} = conn ->
        conn

      _ ->
        Process.sleep(5)
        ready(client)
    end
  end

  test "an oversized server handler send reports the encode failure" do
    %{conn: conn} = pair(limits: [max_packet_bytes: 1024])
    message = {:command, String.duplicate("x", 2048)}
    assert :ok = Connection.notify(conn, {:actions, [{:send, message}]})

    assert_receive {:nodewire, :disconnected, %{id: id},
                    %Error{stage: :encode, code: :packet_too_large}},
                   1000

    assert id == conn.id
    assert_receive {:connection_closed, :server, %Error{stage: :encode, code: :packet_too_large}}
  end

  test "an invalid client handler send is reported in client status" do
    %{client: client, client_conn: conn} = pair([])
    assert :ok = Connection.notify(conn, {:actions, [{:send, {:result, :invalid}}]})

    assert_receive {:connection_closed, :client,
                    %Error{stage: :outgoing_validation, code: :rejected_payload}},
                   1000

    assert %Error{stage: :outgoing_validation, code: :rejected_payload} =
             Client.status(client).reason
  end

  test "a failed handler write is a transport loss that the client retries" do
    %{client: client, client_conn: conn, proxy: proxy} =
      pair([],
        send_timeout_ms: 200,
        reconnect: [enabled: true],
        limits: [max_pending_bytes: 40_000_000]
      )

    stall(TestTLS.name(), proxy)
    send = {:send, {:result, String.duplicate("a", @bytes)}}
    assert :ok = Connection.notify(conn, {:actions, [send, send]})
    assert_receive {:connection_closed, :client, :transport_closed}, 3000
    assert_receive {:reconnect_scheduled, :client, :transport_closed}, 3000
    assert Client.status(client).reason == :transport_closed
  end

  test "a failed public write is a transport loss that the client retries" do
    %{client: client, proxy: proxy} =
      pair([], send_timeout_ms: 200, reconnect: [enabled: true])

    stall(TestTLS.name(), proxy)
    payload = String.duplicate("a", @bytes)
    results = for _ <- 1..2, do: Client.send(client, {:result, payload})
    assert {:error, {:outcome_unknown, :write_failed}} in results
    assert_receive {:reconnect_scheduled, :client, :transport_closed}, 3000
  end

  test "a failing post-send hook in a handler send is retried" do
    %{client: client, client_conn: conn} = pair([], reconnect: [enabled: true])
    assert :ok = Connection.notify(conn, {:actions, [{:send, {:result, %{}}, [tag: :crash]}]})
    assert_receive {:connection_closed, :client, :send_failed}, 1000
    assert_receive {:reconnect_scheduled, :client, :send_failed}, 1000
    assert Client.status(client).reason == :send_failed
  end

  test "rejected frame telemetry carries the sanitized failure" do
    %{client_conn: conn} = pair([])
    assert :ok = Connection.send(conn, {:result, "reject"}, [])

    assert_receive {:frame_rejected, :server,
                    %Error{stage: :validation, code: :application_rejected}},
                   1000
  end
end
