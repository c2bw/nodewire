defmodule NodeWire.SocketDefaultsTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestTLS}
  alias NodeWire.Transport.TLS

  defp server(tls) do
    transport = {:tls, [port: 0, options: tls ++ TestTLS.server_options()]}
    start_supervised!({Server, TestTLS.server_opts(self(), transport: transport)})
  end

  # Connections the server can hold while its acceptor is busy.
  defp queued(server, attempts) do
    listener = Server.child(server, NodeWire.Server.Listener)
    {:links, links} = Process.info(listener, :links)
    [acceptor] = for pid <- links, is_pid(pid), pid != server, do: pid
    :erlang.suspend_process(acceptor)
    port = Server.port(server)

    results =
      1..attempts
      |> Task.async_stream(fn _ -> :gen_tcp.connect(~c"localhost", port, [], 500) end,
        max_concurrency: attempts
      )
      |> Enum.count(&match?({:ok, {:ok, _}}, &1))

    :erlang.resume_process(acceptor)
    results
  end

  test "a burst of connections waits for the acceptor instead of being dropped" do
    assert queued(server([]), 100) == 100
  end

  test "an explicit backlog is kept" do
    assert queued(server(backlog: 5), 100) < 20
  end

  test "consecutive small messages are not held back" do
    server = server([])
    start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server))})
    assert_receive {:nodewire, :ready, _, nil}, 2000

    # Each command is answered with two messages; delayed ACKs would add 40 ms.
    times =
      for i <- 1..21 do
        started = System.monotonic_time(:millisecond)
        Server.send(server, "node-01", {:command, i})
        assert_receive {:result, ^i, _, _}, 1000
        elapsed = System.monotonic_time(:millisecond) - started
        Process.sleep(5)
        elapsed
      end

    assert Enum.at(Enum.sort(times), 10) < 25
  end

  test "an explicit nodelay is kept" do
    tls = [nodelay: false] ++ TestTLS.server_options()
    opts = TestTLS.server_opts(self(), transport: {:tls, [port: 0, options: tls]})
    assert TLS.socket_options(Config.build(opts, :server), :handshake)[:nodelay] == false
  end

  test "servers allow 1,024 simultaneous handshakes" do
    assert Config.build(TestTLS.server_opts(self()), :server).limits[:max_handshakes] == 1024
  end
end
