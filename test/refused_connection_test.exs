defmodule NodeWire.RefusedConnectionTest do
  use ExUnit.Case
  alias NodeWire.{Client, Server, TestTLS}

  setup do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach(
      id,
      [:node_wire, :connection_refused],
      fn _, _, metadata, _ -> send(test, {:refused, metadata}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp server(extra) do
    opts = TestTLS.server_opts(self(), [name: NodeWire.RefusingServer] ++ extra)
    start_supervised!({Server, opts})
  end

  defp connect(server), do: :gen_tcp.connect(~c"localhost", Server.port(server), [])

  test "a failed TLS handshake is reported" do
    server = server([])
    {:ok, socket} = connect(server)
    :gen_tcp.send(socket, "GET / HTTP/1.1\r\n\r\n")
    assert_receive {:refused, metadata}, 1000
    assert %{reason: :tls_handshake_failed, role: :server} = metadata
    assert metadata.server == NodeWire.RefusingServer
  end

  test "a failed TLS handshake is reported before a peer that stays open is closed" do
    server = server([])
    {:ok, socket} = :gen_tcp.connect(~c"localhost", Server.port(server), active: false)
    :gen_tcp.send(socket, "GET / HTTP/1.1\r\n\r\n")
    assert_receive {:refused, %{reason: :tls_handshake_failed}}, 1000
    :gen_tcp.close(socket)
  end

  test "running out of handshake slots is reported" do
    server = server(limits: [max_handshakes: 1])
    {:ok, _idle} = connect(server)
    Process.sleep(50)
    {:ok, _refused} = connect(server)
    assert_receive {:refused, %{reason: :max_handshakes}}, 1000
  end

  test "running out of connections is reported" do
    server = server(limits: [max_connections: 1])
    port = Server.port(server)
    start_supervised!({Client, TestTLS.client_opts(self(), port)}, id: :first)
    assert_receive {:nodewire, :ready, _, nil}, 2000

    start_supervised!({Client, TestTLS.client_opts(self(), port)}, id: :second)
    assert_receive {:refused, %{reason: :max_connections}}, 1000
  end
end
