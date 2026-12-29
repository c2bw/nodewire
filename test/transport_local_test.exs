defmodule NodeWire.TransportLocalTest do
  use ExUnit.Case, async: true
  alias NodeWire.{ApiHandler, ApiProtocol, Client, Server}

  defp opts(name, extra \\ []),
    do:
      Keyword.merge(
        [
          protocols: [ApiProtocol],
          handler: ApiHandler,
          handler_args: %{test: self()},
          transport: {:local, name: name}
        ],
        extra
      )

  test "it needs a name, and takes nothing else" do
    for transport <- [[], [name: "text"], [name: nil], [name: :a, port: 1]] do
      assert_raise ArgumentError, fn ->
        Server.child_spec(opts(:a, transport: {:local, transport}))
      end
    end

    assert_raise ArgumentError, ~r/name/, fn ->
      Server.child_spec(opts(:a, transport: {:tls, [port: 0, name: :a]}))
    end
  end

  test "a client without a server retries, and finds it later" do
    retry = [reconnect: [initial_interval_ms: 20, interval_ms: 50]]
    client = start_supervised!({Client, opts(:local_late, retry)})
    Process.sleep(100)
    assert %{state: :disconnected} = Client.status(client)
    server = start_supervised!({Server, opts(:local_late, lifecycle_observer: self())})
    assert_receive {:nodewire, :ready, %{transport: :local, peer: nil}, nil}, 2000
    assert Server.port(server) == nil
    assert Server.reload_certs(server) == :ok
  end

  test "the name is free again once a server stops, and only then" do
    for _ <- 1..20 do
      start_supervised!({Server, opts(:local_name)})
      Process.flag(:trap_exit, true)
      assert {:error, _} = Server.start_link(opts(:local_name))
      stop_supervised!(Server)
    end
  end

  @tag :capture_log
  test "a listener that failed is replaced at once" do
    server = start_supervised!({Server, opts(:local_replaced, lifecycle_observer: self())})

    for _ <- 1..3 do
      old = Server.child(server, Server.Listener)
      ref = Process.monitor(old)
      Process.exit(old, :kill)
      assert_receive {:DOWN, ^ref, _, _, _}
      # Answers once the supervisor has replaced it.
      Supervisor.which_children(server)
    end

    start_supervised!({Client, opts(:local_replaced)})
    assert_receive {:nodewire, :ready, _, nil}, 2000
  end

  test "messages sent before a close arrive in order" do
    server = start_supervised!({Server, opts(:local_close, lifecycle_observer: self())})
    client = start_supervised!({Client, opts(:local_close)})
    assert_receive {:nodewire, :ready, _, nil}, 2000
    for n <- 1..200, do: :ok = Server.send(server, "agent", {:note, n})
    :ok = Server.disconnect(server, "agent")
    for n <- 1..200, do: assert_receive({:message, :client, {:note, ^n}})
    assert is_pid(client)
  end

  test "connections leave no processes behind" do
    server = start_supervised!({Server, opts(:local_leak, lifecycle_observer: self())})
    client = start_supervised!({Client, opts(:local_leak)})
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    pipe = :sys.get_state(conn.owner).link.pipe
    ref = Process.monitor(pipe)
    Process.exit(conn.owner, :kill)
    assert_receive {:DOWN, ^ref, _, _, :normal}, 2000
    assert {is_pid(server), is_pid(client)} == {true, true}
  end
end
