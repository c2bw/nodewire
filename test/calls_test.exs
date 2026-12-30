defmodule NodeWire.CallsTest do
  use ExUnit.Case, async: true
  alias NodeWire.{ApiHandler, ApiProtocol, Client, Connection, NoCallHandler, Server}

  @files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
  @ca [cacertfile: "test/fixtures/ca.pem"]

  defp opts(extra),
    do:
      Keyword.merge(
        [protocols: [ApiProtocol], handler: ApiHandler, handler_args: %{test: self()}],
        extra
      )

  # {server, client, the server's connection}
  defp pair(transport, extra \\ [], client_extra \\ []) do
    name = :"calls-#{System.unique_integer([:positive])}"
    listen = if transport == :local, do: [name: name], else: [port: 0, options: @files]
    server = start_supervised!({Server, opts([transport: {transport, listen}] ++ extra)})
    {:ok, []} = Server.subscribe(server)

    connect =
      if transport == :local,
        do: [name: name],
        else: [host: "localhost", port: Server.port(server), options: @ca]

    client =
      start_supervised!(
        {Client,
         opts([transport: {transport, connect}, reconnect: [enabled: false]] ++ client_extra)}
      )

    assert_receive {:nodewire, :ready, conn, nil}, 5000
    eventually(fn -> Client.status(client).connection end)
    {server, client, conn}
  end

  defp eventually(fun, attempts \\ 500) do
    cond do
      result = fun.() -> result
      attempts == 0 -> flunk("condition not met")
      true -> Process.sleep(10) && eventually(fun, attempts - 1)
    end
  end

  defp calls(conn), do: map_size(:sys.get_state(conn.owner).calls)

  for transport <- [:local, :tls, :quic] do
    @tag transport: transport
    test "both sides can ask and answer on #{transport}", %{transport: transport} do
      {server, client, _} = pair(transport)
      job = {:job, %{"text" => "hi"}}
      assert Server.call(server, "agent", job) == {:ok, %{"text" => "HI", "ok" => true}}
      # Both the protocol's validation and the handler saw it.
      assert_received {:called, :job, %{"text" => "hi", "ok" => true}}
      assert Client.call(client, {:lookup, "key"}) == {:ok, %{"value" => "key"}}
    end

    @tag transport: transport
    test "replies find their callers in any order on #{transport}", %{transport: transport} do
      {server, _, _} = pair(transport)

      tasks =
        for n <- 1..50 do
          text = if rem(n, 2) == 0, do: "later", else: "t#{n}"

          {text,
           Task.async(fn -> Server.call(server, "agent", {:chunk, %{"text" => text}}, key: n) end)}
        end

      froms =
        for _ <- 1..25 do
          assert_receive {:open, from}, 5000
          from
        end

      for from <- Enum.reverse(froms),
          do: assert(Connection.reply(from, %{"text" => "done"}) == :ok)

      for {text, task} <- tasks do
        expected = if text == "later", do: "done", else: String.upcase(text)
        assert {:ok, %{"text" => ^expected}} = Task.await(task)
      end
    end
  end

  test "actions run after the reply" do
    {server, _, _} = pair(:local)
    assert {:ok, %{"text" => "NOTE"}} = Server.call(server, "agent", {:job, %{"text" => "note"}})
    assert_receive {:message, :server, {:note, 1}}
  end

  test "a sent message still goes to handle_message" do
    {server, _, _} = pair(:local)
    assert Server.send(server, "agent", {:job, %{"text" => "x"}}) == :ok
    assert_receive {:message, :client, {:job, %{"text" => "x"}}}
    refute_received {:called, _, _}
  end

  test "a late reply is ignored" do
    {server, _, conn} = pair(:local)
    late = {:job, %{"text" => "later"}}

    assert Server.call(server, "agent", late, timeout_ms: 100) ==
             {:error, {:outcome_unknown, :timeout}}

    assert_receive {:open, from}
    eventually(fn -> calls(conn) == 0 end)
    assert Connection.reply(from, %{"text" => "late"}) == :ok
    assert {:ok, %{"text" => "A"}} = Server.call(server, "agent", {:job, %{"text" => "a"}})
    refute_received {:nodewire, :disconnected, _, _}
  end

  test "a second reply is ignored" do
    {server, _, _} = pair(:local)
    task = Task.async(fn -> Server.call(server, "agent", {:job, %{"text" => "later"}}) end)
    assert_receive {:open, from}
    for text <- ["first", "second"], do: :ok = Connection.reply(from, %{"text" => text})
    assert {:ok, %{"text" => "first"}} = Task.await(task)
    assert {:ok, %{"text" => "A"}} = Server.call(server, "agent", {:job, %{"text" => "a"}})
  end

  test "a caller that exits is forgotten" do
    {server, _, conn} = pair(:local)

    pid =
      spawn(fn ->
        Server.call(server, "agent", {:job, %{"text" => "later"}}, timeout_ms: :infinity)
      end)

    assert_receive {:open, _}
    assert calls(conn) == 1
    Process.exit(pid, :kill)
    eventually(fn -> calls(conn) == 0 end)
    assert %{callers: callers} = :sys.get_state(conn.owner)
    assert callers == %{}
  end

  test "callers learn that the connection ended" do
    for ending <- ["crash", "stop", :disconnect] do
      {server, client, _} = pair(:local)
      text = if is_binary(ending), do: ending, else: "later"
      task = Task.async(fn -> Server.call(server, "agent", {:job, %{"text" => text}}) end)

      if ending == :disconnect do
        assert_receive {:open, _}
        :ok = Client.disconnect(client)
      end

      assert Task.await(task) == {:error, {:outcome_unknown, :connection_lost}}
      assert Server.call(server, "agent", {:job, %{"text" => "a"}}) == {:error, :not_connected}
      stop_supervised!(Client)
      stop_supervised!(Server)
    end
  end

  test "an invalid reply closes the connection" do
    {server, client, _} = pair(:local)

    assert Server.call(server, "agent", {:job, %{"text" => "bad"}}) ==
             {:error, {:outcome_unknown, :connection_lost}}

    eventually(fn -> match?(%{code: :bad_text}, Client.status(client).reason) end)
  end

  test "an invalid late reply is reported to whoever sends it" do
    {server, _, _} = pair(:local)
    task = Task.async(fn -> Server.call(server, "agent", {:job, %{"text" => "later"}}) end)
    assert_receive {:open, from}

    assert {:error, {:invalid_outbound, %{code: :bad_text}}} =
             Connection.reply(from, %{"text" => 1})

    assert Connection.reply(from, %{"text" => "ok"}) == :ok
    assert {:ok, _} = Task.await(task)
  end

  test "a peer that can't answer says so" do
    {server, _, _} = pair(:local, [], handler: NoCallHandler)
    assert Server.call(server, "agent", {:job, %{"text" => "a"}}) == {:error, :not_supported}
    assert Server.send(server, "agent", {:job, %{"text" => "a"}}) == :ok
  end

  # Waiting for an answer takes no place among pending sends, of which 256 are allowed.
  test "many calls can be open at once" do
    {server, _, conn} = pair(:local)

    # One after the other, so that the queue isn't what is tested.
    {tasks, froms} =
      Enum.unzip(
        for _ <- 1..600 do
          task =
            Task.async(fn ->
              Server.call(server, "agent", {:job, %{"text" => "later"}}, timeout_ms: 20_000)
            end)

          assert_receive {:open, from}, 5000
          {task, from}
        end
      )

    assert calls(conn) == 600

    for from <- froms do
      assert Connection.reply(from, %{"text" => "x"}) == :ok
    end

    assert Enum.all?(Task.await_many(tasks), &match?({:ok, _}, &1))
  end

  test "calls that can't be made" do
    {server, client, conn} = pair(:local, limits: [max_calls: 1])

    assert Server.call(server, "agent", {:note, 1}) ==
             {:error, {:invalid_outbound, :no_reply_declared}}

    assert {:error, {:invalid_outbound, %{code: :bad_text}}} =
             Server.call(server, "agent", {:job, %{"text" => 1}})

    assert Server.call(server, "agent", :job) == {:error, {:invalid_outbound, :invalid_message}}
    assert calls(conn) == 0
    assert Server.call(server, "nobody", {:job, %{}}) == {:error, :not_connected}
    # Only the server sends jobs.
    assert Client.call(client, {:job, %{"text" => "a"}}) ==
             {:error, {:message_not_allowed, :ready}}

    task = Task.async(fn -> Server.call(server, "agent", {:job, %{"text" => "later"}}) end)
    assert_receive {:open, from}
    assert Server.call(server, "agent", {:job, %{"text" => "a"}}) == {:error, :busy}
    :ok = Connection.reply(from, %{"text" => "x"})
    assert {:ok, _} = Task.await(task)
    assert {:ok, _} = Server.call(server, "agent", {:job, %{"text" => "a"}})
  end

  test "the capability for calls stays internal" do
    {_, client, conn} = pair(:local)
    assert conn.capabilities == ["jobs.v1"]
    assert Client.status(client).connection.capabilities == ["jobs.v1"]
  end

  test "a finished call emits an event" do
    {server, _, conn} = pair(:local)
    test = self()
    name = "calls-#{inspect(test)}"
    id = conn.id

    :telemetry.attach(
      name,
      [:node_wire, :call_finished],
      fn _, measured, metadata, _ ->
        if metadata.connection_id == id,
          do: send(test, {:finished, measured.duration, metadata.message_type, metadata.reason})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(name) end)
    {:ok, _} = Server.call(server, "agent", {:job, %{"text" => "a"}})
    assert_receive {:finished, duration, :job, nil} when duration > 0
    {:error, _} = Server.call(server, "agent", {:job, %{"text" => "later"}}, timeout_ms: 50)
    assert_receive {:finished, _, :job, :timeout}
  end

  test "broadcast returns each agent's result" do
    {server, client, _} = pair(:local)
    {:local, connect} = :sys.get_state(client).c.opts[:transport]

    start_supervised!(
      {Client,
       opts(transport: {:local, connect}, handler_args: %{test: self(), identity: "other"})},
      id: :other
    )

    assert_receive {:nodewire, :ready, %{identity: "other"}, nil}, 5000
    assert Server.broadcast(server, {:note, 7}) == %{"agent" => :ok, "other" => :ok}
    for _ <- 1..2, do: assert_receive({:message, :client, {:note, 7}})

    assert Server.broadcast(server, {:note, 8}, to: ["agent", "gone"]) ==
             %{"agent" => :ok, "gone" => {:error, :not_connected}}

    assert Server.broadcast(server, {:note, 9}, to: &(&1.identity == "other")) == %{
             "other" => :ok
           }

    assert Server.broadcast(server, {:note, 9}, to: []) == %{}
  end
end
