defmodule NodeWire.CertsTest do
  use ExUnit.Case, async: true
  alias NodeWire.{ApiHandler, ApiProtocol, Certs, Client, Server}

  setup do
    dir =
      Path.join(
        System.tmp_dir!(),
        "nodewire-certs-#{System.pid()}-#{System.unique_integer([:positive])}"
      )

    on_exit(fn -> File.rm_rf!(dir) end)
    %{dir: dir}
  end

  defp connect(transport, paths, host) do
    base = [protocols: [ApiProtocol], handler: ApiHandler, handler_args: %{test: self()}]
    files = [certfile: paths.cert, keyfile: paths.key]
    listen = {transport, [port: 0, options: files]}
    server = start_supervised!({Server, base ++ [transport: listen, lifecycle_observer: self()]})

    to =
      {transport, [host: host, port: Server.port(server), options: [cacertfile: paths.ca]]}

    client =
      start_supervised!({Client, base ++ [transport: to, reconnect: [enabled: false]]})

    result(client, 500)
  end

  defp result(client, attempts) do
    case Client.status(client) do
      %{state: :negotiated} -> :ok
      %{reason: reason} when reason != nil -> reason
      _ when attempts > 0 -> Process.sleep(10) && result(client, attempts - 1)
    end
  end

  for transport <- [:tls, :quic] do
    test "they work on #{transport}, for the given hosts only", %{dir: dir} do
      paths = Certs.generate!(dir)
      assert connect(unquote(transport), paths, "localhost") == :ok
      stop_supervised!(Client)
      stop_supervised!(Server)
      assert connect(unquote(transport), paths, "127.0.0.1") == :ok
      stop_supervised!(Client)
      stop_supervised!(Server)

      # In another directory, because :ssl caches files by their path.
      other = Certs.generate!(Path.join(dir, "other"), hosts: ["agents.example.com"])
      assert connect(unquote(transport), other, "localhost") == :tls_verification_failed
    end
  end

  test "existing files are kept, and the key is private", %{dir: dir} do
    paths = Certs.generate!(dir)
    key = File.read!(paths.key)
    assert_raise ArgumentError, ~r/already exists/, fn -> Certs.generate!(dir) end
    assert File.read!(paths.key) == key
    assert Bitwise.band(File.stat!(paths.key).mode, 0o777) == 0o600
    Certs.generate!(dir, force: true)
    refute File.read!(paths.key) == key
    assert_raise ArgumentError, fn -> Certs.generate!(dir, hosts: [], force: true) end
  end

  test "the mix task writes them", %{dir: dir} do
    Mix.shell(Mix.Shell.Process)
    on_exit(fn -> Mix.shell(Mix.Shell.IO) end)
    Mix.Tasks.NodeWire.Gen.Certs.run(["--out", dir, "--host", "a.local", "--host", "10.0.0.1"])
    assert_received {:mix_shell, :info, [text]}
    assert text =~ Path.join(dir, "server.key")

    assert_raise Mix.Error, ~r/--force/, fn ->
      Mix.Tasks.NodeWire.Gen.Certs.run(["--out", dir])
    end
  end
end
