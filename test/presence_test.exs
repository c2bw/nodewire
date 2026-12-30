defmodule NodeWire.PresenceTest do
  use ExUnit.Case, async: true
  alias NodeWire.{ApiHandler, ApiProtocol, Client, Server}

  defp opts(extra),
    do:
      Keyword.merge(
        [protocols: [ApiProtocol], handler: ApiHandler, handler_args: %{test: self()}],
        extra
      )

  defp server(extra \\ []) do
    name = :"presence-#{System.unique_integer([:positive])}"
    server = start_supervised!({Server, opts([transport: {:local, name: name}] ++ extra)})
    {server, name}
  end

  defp client(name, identity) do
    start_supervised!(
      {Client,
       opts(
         transport: {:local, name: name},
         handler_args: %{test: self(), identity: identity},
         reconnect: [initial_interval_ms: 20, interval_ms: 50]
       )},
      id: identity
    )
  end

  # The server is ready before the client is.
  defp ready(client, attempts \\ 500) do
    cond do
      match?(%{connection: %{phase: :ready}}, Client.status(client)) -> client
      attempts == 0 -> flunk("not ready")
      true -> Process.sleep(10) && ready(client, attempts - 1)
    end
  end

  test "subscribers get the current list and every change" do
    {server, name} = server()
    assert Server.subscribe(server) == {:ok, []}
    client = client(name, "a")
    assert_receive {:nodewire, :connected, %{identity: "a", id: id}, nil}, 2000
    assert_receive {:nodewire, :ready, %{id: ^id}, nil}

    # Another subscriber, and the first again
    assert {:ok, [%{id: ^id, phase: :ready}]} =
             Task.await(Task.async(fn -> Server.subscribe(server) end))

    assert {:ok, [%{id: ^id}]} = Server.subscribe(server)
    ready(client)
    stop_supervised!("a")
    assert_receive {:nodewire, :disconnected, %{id: ^id}, :client_shutdown}, 2000
    refute_received {:nodewire, _, _, _}

    assert Server.unsubscribe(server) == :ok
    client(name, "b")
    refute_receive {:nodewire, _, _, _}, 200
  end

  test "handlers put metadata on a connection" do
    {server, name} = server(lifecycle_observer: self())
    {:ok, []} = Server.subscribe(server)
    client = client(name, "a")
    # From authenticate/3
    assert_receive {:nodewire, :ready, %{metadata: %{group: "a"}}, nil}, 2000
    assert :ok = Client.send(ready(client), {:note, %{"meta" => 5}})
    assert_receive {:nodewire, :updated, %{metadata: %{group: "a", note: 5}}, nil}, 1000
    assert {:ok, %{metadata: %{note: 5}}} = Server.connection(server, "a")
    # It isn't sent to the other side.
    assert Client.status(client).connection.metadata == %{}
  end

  test "an observer isn't sent :updated" do
    test = self()

    observer =
      spawn_link(fn ->
        Stream.repeatedly(fn -> receive do: (m -> send(test, {:observed, elem(m, 1)})) end)
        |> Stream.run()
      end)

    {server, name} = server(lifecycle_observer: observer)
    client = client(name, "a")
    assert_receive {:observed, :connected}, 2000
    assert_receive {:observed, :ready}
    :ok = Client.send(ready(client), {:note, %{"meta" => 5}})
    :ok = Server.disconnect(server, "a")
    assert_receive {:observed, :disconnected}
    refute_received {:observed, :updated}
  end

  @tag :capture_log
  test "subscriptions survive a failure inside the server" do
    {server, name} = server()
    {:ok, []} = Server.subscribe(server)
    client(name, "a")
    assert_receive {:nodewire, :connected, %{id: first}, nil}, 2000
    assert_receive {:nodewire, :ready, %{id: ^first}, nil}

    for {part, n} <- [{Server.Registry, 1}, {DynamicSupervisor, 2}, {Server.Listener, 3}] do
      Process.exit(Server.child(server, part), :kill)

      if n < 3 do
        assert_receive {:nodewire, :disconnected, %{identity: "a"}, _}, 2000
        assert_receive {:nodewire, :connected, %{id: id}, nil}, 5000
        assert_receive {:nodewire, :ready, %{id: ^id}, nil}, 5000
        refute id == first
      end
    end

    # Losing only the listener ends nothing.
    refute_receive {:nodewire, _, _, _}, 300
    client(name, "b")
    assert_receive {:nodewire, :ready, %{identity: "b"}, nil}, 5000
    {:ok, conns} = Server.subscribe(server)
    assert conns |> Enum.map(& &1.identity) |> Enum.sort() == ["a", "b"]
  end

  test "stopping the server reports every connection" do
    {server, name} = server()
    {:ok, []} = Server.subscribe(server)
    for id <- ["a", "b"], do: client(name, id)
    for id <- ["a", "b"], do: assert_receive({:nodewire, :ready, %{identity: ^id}, nil}, 2000)
    :ok = stop_supervised(Server)
    for id <- ["a", "b"], do: assert_received({:nodewire, :disconnected, %{identity: ^id}, _})
  end

  test "subscribers that exit are forgotten" do
    {server, _} = server()
    Task.await(Task.async(fn -> Server.subscribe(server) end))
    presence = Server.child(server, Server.Presence)
    Process.sleep(20)
    assert :sys.get_state(presence).subscribers == %{}
  end
end
