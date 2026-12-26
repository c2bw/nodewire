defmodule NodeWire.ClientDeadlineTest do
  use ExUnit.Case
  alias NodeWire.{Client, Server, TestTLS}

  test "a TLS deadline queued behind tls_connected does not kill the session" do
    test = self()
    handler = make_ref()

    # Holds the client session in its handshake, just after it reports TLS success.
    :telemetry.attach(
      handler,
      [:node_wire, :handshake_started],
      fn _, _, %{role: role}, _ ->
        if role == :client do
          send(test, {:handshaking, self()})
          receive do: (:continue -> :ok)
        end
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    server = start_supervised!({Server, TestTLS.server_opts(self())})

    client =
      start_supervised!(
        {Client, TestTLS.client_opts(self(), Server.port(server), tls_handshake_timeout_ms: 500)}
      )

    # Pause the client so the deadline expires before it handles :tls_connected.
    :sys.suspend(client)
    assert_receive {:handshaking, session}, 2000
    monitor = Process.monitor(session)
    Process.sleep(600)

    assert {:messages, [{:tls_connected, ^session}, {:deadline, _}]} =
             Process.info(client, :messages)

    :sys.resume(client)
    # Replies only after both queued messages have been handled.
    assert %{reason: nil} = Client.status(client)

    send(session, :continue)
    assert_receive {:nodewire, :ready, _, nil}, 2000
    refute_received {:DOWN, ^monitor, _, _, _}
    assert %{state: :negotiated, reason: nil} = Client.status(client)
  end
end
