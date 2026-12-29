defmodule NodeWire.ReloadCertsTest do
  use ExUnit.Case
  alias NodeWire.{Client, Server, TestTLS}

  setup do
    dir =
      Path.join(
        System.tmp_dir!(),
        "nodewire-#{System.pid()}-#{System.unique_integer([:positive])}"
      )

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    files = %{cert: Path.join(dir, "server.pem"), key: Path.join(dir, "server.key")}
    File.cp!("test/fixtures/server.pem", files.cert)
    File.cp!("test/fixtures/server.key", files.key)
    Map.put(files, :new_ca, "test/fixtures/renewed_ca.pem")
  end

  # By a certificate for localhost from another CA
  defp replace(files) do
    File.cp!("test/fixtures/renewed_server.pem", files.cert)
    File.cp!("test/fixtures/renewed_server.key", files.key)
  end

  defp server(transport, files) do
    options = [certfile: files.cert, keyfile: files.key]
    listen = {transport, [port: 0, options: options]}
    start_supervised!({Server, TestTLS.server_opts(self(), transport: listen)})
  end

  # Returns :ready or the reason why it couldn't connect.
  defp connect(transport, server, ca, identity) do
    connect =
      {transport, [host: "localhost", port: Server.port(server), options: [cacertfile: ca]]}

    args = %{test: self(), identity: identity}
    opts = TestTLS.client_opts(self(), 1, transport: connect, handler_args: args)
    client = start_supervised!({Client, opts}, id: identity)
    result(client, server, identity, 300)
  end

  defp result(client, server, identity, attempts) do
    cond do
      match?({:ok, %{phase: :ready}}, Server.connection(server, identity)) -> :ready
      reason = Client.status(client).reason -> reason
      attempts == 0 -> :timeout
      true -> Process.sleep(10) && result(client, server, identity, attempts - 1)
    end
  end

  for transport <- [:tls, :quic] do
    test "a renewed certificate serves new connections on #{transport}", files do
      transport = unquote(transport)
      server = server(transport, files)
      assert connect(transport, server, "test/fixtures/ca.pem", "old") == :ready
      {:ok, %{id: id}} = Server.connection(server, "old")

      replace(files)
      assert connect(transport, server, files.new_ca, "early") == :tls_verification_failed

      assert Server.reload_certs(server) == :ok
      assert connect(transport, server, files.new_ca, "new") == :ready

      assert connect(transport, server, "test/fixtures/ca.pem", "outdated") ==
               :tls_verification_failed

      assert {:ok, %{id: ^id}} = Server.connection(server, "old")
      assert Server.send(server, "old", {:command, 1}) == :ok
    end
  end

  test "unusable files keep the current certificate on quic", files do
    server = server(:quic, files)
    File.write!(files.cert, "not a certificate")
    assert {:error, _} = Server.reload_certs(server)
    File.rm!(files.cert)
    assert {:error, _} = Server.reload_certs(server)
    assert connect(:quic, server, "test/fixtures/ca.pem", "node") == :ready
  end
end
