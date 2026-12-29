defmodule NodeWire.ClientDeadlineTest do
  use ExUnit.Case
  alias NodeWire.{Client, Server, TestTLS}

  test "a TLS deadline queued behind tls_connected does not kill the session" do
    test = self()
    handler = make_ref()

    # Holds the client session just before and just after it reports TLS success.
    :telemetry.attach_many(
      handler,
      [[:node_wire, :tls_connected], [:node_wire, :handshake_started]],
      fn [_, event], _, %{role: role}, _ ->
        if role == :client do
          send(test, {event, self()})
          receive do: (:continue -> :ok)
        end
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    server = start_supervised!({Server, TestTLS.server_opts(self())})
    client = start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server))})

    assert_receive {:tls_connected, session}, 2000
    monitor = Process.monitor(session)
    :sys.suspend(client)
    send(session, :continue)
    assert_receive {:handshake_started, ^session}, 2000

    # As if the timer had fired now.
    send(client, {:deadline, :sys.get_state(client).deadline})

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
