defmodule NodeWire.QuicDataTest do
  use ExUnit.Case, async: true
  alias NodeWire.{Config, TestTLS}
  alias NodeWire.Transport.QUIC
  alias NodeWire.Transport.QUIC.Record

  @ca "test/fixtures/ca.pem"
  @server_files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]

  # Each end runs in its own process, like a session, and reports {name, event}.
  defp start(name, setup) do
    test = self()
    spawn_link(fn -> loop(name, test, setup.()) end)
  end

  defp loop(name, test, conn) do
    receive do
      {:run, fun} ->
        loop(name, test, fun.(conn))

      message ->
        case QUIC.handle_message(message, conn) do
          {events, conn} ->
            for event <- events, do: send(test, {name, event})

            asked =
              if Enum.any?(events, &match?({:frame, _}, &1)), do: QUIC.next(conn), else: conn

            loop(name, test, asked)

          :unknown ->
            loop(name, test, conn)
        end
    end
  end

  defp run(pid, fun), do: send(pid, {:run, fun})

  defp call(pid, fun) do
    test = self()
    ref = make_ref()

    run(pid, fn conn ->
      {result, conn} = fun.(conn)
      send(test, {ref, result})
      conn
    end)

    receive do
      {^ref, result} -> result
    after
      5_000 -> flunk("the end didn't answer")
    end
  end

  defp send_message(pid, lane, frame) do
    call(pid, fn conn ->
      ref = make_ref()
      {:pending, conn} = QUIC.send_message(conn, lane, ref, frame)
      {ref, conn}
    end)
  end

  # Reports {:awaited, milliseconds, events}.
  defp await(pid) do
    test = self()

    run(pid, fn conn ->
      {elapsed, {events, conn}} = :timer.tc(fn -> QUIC.await(conn) end, :millisecond)
      send(test, {:awaited, elapsed, events})
      conn
    end)
  end

  defp listen(extra) do
    transport = {:quic, [port: 0, options: [ip: "127.0.0.1"] ++ @server_files]}
    config = Config.build(TestTLS.server_opts(self(), [transport: transport] ++ extra), :server)
    {:ok, listener} = QUIC.listen(config)
    on_exit(fn -> QUIC.close_listener(listener) end)
    {listener, config}
  end

  # A server that has read the first frame.
  defp accept(listener, config) do
    {:ok, pending} = QUIC.accept(listener)
    {:ok, conn} = QUIC.handshake(pending, config)
    {:ok, "hello", conn} = QUIC.recv_control(conn, 5_000)
    conn
  end

  defp connect(listener) do
    port = QUIC.port(listener)
    transport = {:quic, [host: "localhost", port: port, options: [cacertfile: @ca]]}

    {:ok, conn} =
      QUIC.connect(Config.build(TestTLS.client_opts(self(), port, transport: transport), :client))

    {:ok, conn} = QUIC.send_control(conn, "hello")
    conn
  end

  defp ready(conn),
    do: conn |> QUIC.activate() |> QUIC.ordering_point(:enter) |> QUIC.allow_lanes()

  defp accept_and_activate(conn) do
    {:ok, conn} = QUIC.send_control(conn, "accept")
    ready(conn)
  end

  defp pair(extra \\ []) do
    {listener, config} = listen(extra)

    server =
      start(:server, fn -> listener |> accept(config) |> accept_and_activate() |> QUIC.next() end)

    client =
      start(:client, fn ->
        {:ok, "accept", conn} = QUIC.recv_control(connect(listener), 5_000)
        conn |> ready() |> QUIC.next()
      end)

    {client, server}
  end

  # A ready server and a raw client that has shaken hands.
  defp raw(opts \\ []) do
    {listener, config} = listen(Keyword.get(opts, :config, []))

    server =
      start(:server, fn -> listener |> accept(config) |> accept_and_activate() |> QUIC.next() end)

    options = [cacertfile: @ca, alpn: ["nodewire/1"]] ++ Keyword.get(opts, :options, [])
    {:ok, client} = Quicx.connect("localhost", QUIC.port(listener), options)
    {:ok, control} = Quicx.open_stream(client, :bidi)
    preface = Record.encode(:preface, Keyword.get(opts, :max_lanes, 16))
    :ok = Quicx.send(control, [preface, Record.encode(:frame, "hello")])
    own_lanes = get_in(opts, [:config, :limits, :max_lanes]) || 16

    accept =
      IO.iodata_to_binary([Record.encode(:preface, own_lanes), Record.encode(:frame, "accept")])

    assert read(control, byte_size(accept)) == accept
    hold(control)
    %{conn: client, control: control, server: server}
  end

  defp read(_, 0), do: ""

  defp read(stream, size) do
    {:ok, chunk} = Quicx.recv(stream, size)
    chunk <> read(stream, size - byte_size(chunk))
  end

  defp read_to_end(stream) do
    case Quicx.recv(stream, 0, 5_000) do
      {:ok, _} -> read_to_end(stream)
      :eof -> :ok
    end
  end

  defp open(conn, data) do
    {:ok, stream} = Quicx.open_stream(conn, :uni)
    :ok = Quicx.send(stream, data)
    hold(stream)
  end

  # An unfinished stream is reset once its handle is unused.
  defp hold(stream) do
    on_exit(fn -> Quicx.close(stream) end)
    stream
  end

  defp lane(number, frames, barrier \\ 0),
    do: [Record.encode(:lane, {number, barrier}) | Enum.map(frames, &Record.encode(:frame, &1))]

  defp files(key), do: {:files, {:key, key}}

  defp receive_frames(name, count) do
    for _ <- 1..count do
      assert_receive {^name, {:frame, frame}}, 5_000
      frame
    end
  end

  test "messages of any size cross both ways on every lane" do
    {client, server} = pair()
    # Several pieces, and more than a stream's window
    large = :binary.copy("0123456789abcdef", 200_000)

    for {from, sender, receiver} <- [{client, :client, :server}, {server, :server, :client}] do
      refs =
        for {lane, frame} <- [
              {:default, "a"},
              {:default, large},
              {:default, ""},
              {files("x"), "b"},
              {files("x"), large <> "x"},
              {:none, "c"}
            ],
            do: send_message(from, lane, frame)

      frames = receive_frames(receiver, 6)
      assert Enum.filter(frames, &(&1 in ["a", large, ""])) == ["a", large, ""]
      assert Enum.filter(frames, &(&1 in ["b", large <> "x"])) == ["b", large <> "x"]
      assert "c" in frames
      for ref <- refs, do: assert_receive({^sender, {:sent, ^ref}}, 5_000)
    end
  end

  test "lanes are finished when idle and opened again" do
    {client, server} = pair()
    send_message(client, files("a"), "1")
    assert receive_frames(:server, 1) == ["1"]
    assert call(client, &{Map.keys(&1.lanes), &1}) == [1, :default]
    Process.sleep(1_300)
    assert call(client, &{Map.keys(&1.lanes), &1}) == [:default]
    # The default lane. A later stream opens it for the receiver too.
    assert call(server, &{Map.keys(&1.streams), &1}) == [2]

    send_message(client, files("a"), "2")
    assert receive_frames(:server, 1) == ["2"]
    assert call(client, &{Map.keys(&1.lanes), &1}) == [2, :default]
  end

  test "more keys than lanes are all delivered" do
    {client, _} = pair()
    for n <- 1..200, do: send_message(client, files(n), "#{n}")
    frames = receive_frames(:server, 200)
    assert Enum.sort(frames) == Enum.sort(for n <- 1..200, do: "#{n}")
  end

  test "frames are only returned when asked for, but heartbeats at once" do
    %{conn: raw, control: control, server: server} = raw()
    stream = open(raw, lane(0, ["1", "2", "3"]))
    assert receive_frames(:server, 3) == ["1", "2", "3"]

    # A frame that arrives while the last one is being handled
    frames =
      call(server, fn conn ->
        conn = %{conn | demand: false}
        :ok = Quicx.send(stream, Record.encode(:frame, "4"))
        :ok = Quicx.send(control, Record.encode(:frame, "heartbeat"))
        {conn, events} = handle_for(conn, 200, [])
        {for({:frame, frame} <- events, do: frame), conn}
      end)

    assert frames == ["heartbeat"]
    run(server, &QUIC.next/1)
    assert receive_frames(:server, 1) == ["4"]
  end

  defp handle_for(conn, timeout, events) do
    receive do
      message ->
        case QUIC.handle_message(message, conn) do
          {new, conn} -> handle_for(conn, timeout, events ++ new)
          :unknown -> handle_for(conn, timeout, events)
        end
    after
      timeout -> {conn, events}
    end
  end

  test "a client gets the lanes that overtook ACCEPT in order" do
    {listener, config} = listen([])
    names = for n <- 1..8, do: "#{n}"

    start(:server, fn ->
      conn = accept(listener, config)
      # Everything but ACCEPT
      %{control: control} = conn = ready(conn)

      conn =
        for name <- names, reduce: conn do
          conn ->
            {:pending, conn} = QUIC.send_message(conn, files(name), make_ref(), name)
            conn
        end

      Process.sleep(200)
      :ok = Quicx.send(control, Record.encode(:frame, "accept"))
      conn
    end)

    start(:client, fn ->
      {:ok, "accept", conn} = QUIC.recv_control(connect(listener), 5_000)
      conn |> ready() |> QUIC.next()
    end)

    assert receive_frames(:client, 8) == names
  end

  test "a server gets the lanes that a client opens right after ACCEPT" do
    {listener, config} = listen([])

    server =
      start(:server, fn ->
        conn = accept(listener, config)
        {:ok, conn} = QUIC.send_control(conn, "accept")
        receive do: ({:run, fun} -> fun.(conn))
      end)

    client =
      start(:client, fn ->
        {:ok, "accept", conn} = QUIC.recv_control(connect(listener), 5_000)
        ready(conn)
      end)

    send_message(client, :default, "1")
    ref = send_message(client, files("a"), "2")
    assert_receive {:client, {:sent, ^ref}}, 1000
    Process.sleep(100)
    run(server, &(&1 |> ready() |> QUIC.next()))
    assert Enum.sort(receive_frames(:server, 2)) == ["1", "2"]
  end

  test "sending a heartbeat doesn't lose a lane that just arrived" do
    %{conn: raw, server: server} = raw()

    run(server, fn conn ->
      Process.sleep(200)
      {:ok, conn} = QUIC.send_control(conn, "heartbeat")
      conn
    end)

    open(raw, lane(0, ["1"]))
    assert receive_frames(:server, 1) == ["1"]
  end

  test "invalid input and lost lanes close the connection" do
    for {data, reason} <- [
          {Record.encode(:frame, "no lane record"), :invalid_frame},
          {[lane(1, []), <<1, 4_000_000_000::32>>], :invalid_frame},
          {[lane(1, []), "junk!"], :invalid_frame}
        ] do
      %{conn: raw} = raw()
      open(raw, data)
      assert_receive {:server, {:closed, ^reason}}, 1000
    end

    for data <- [Record.encode(:done, 1), Record.encode(:preface, 1), "junk!"] do
      %{control: control} = raw()
      :ok = Quicx.send(control, data)
      assert_receive {:server, {:closed, :invalid_frame}}, 1000
    end

    %{conn: raw} = raw()
    :ok = Quicx.reset(open(raw, lane(1, ["1"])), 1)
    assert_receive {:server, {:closed, :transport_closed}}, 1000

    %{control: control} = raw()
    :ok = Quicx.finish(control)
    assert_receive {:server, {:closed, :transport_closed}}, 1000

    %{conn: raw} = raw()
    :ok = Quicx.close(raw)
    assert_receive {:server, {:closed, :transport_closed}}, 1000
  end

  test "the QUIC stream limit covers lanes that never say their number" do
    %{conn: raw, server: server} = raw()
    # Twice max_lanes, plus two
    streams = for _ <- 1..34, do: open(raw, <<3>>)
    assert {:error, :timeout} = Quicx.open_stream(raw, :uni, 300)
    assert call(server, &{map_size(&1.streams), &1}) == 34

    :ok = Quicx.send(hd(streams), binary_slice(IO.iodata_to_binary(lane(0, ["1"])), 1..-1//1))
    assert receive_frames(:server, 1) == ["1"]
  end

  test "writes to a peer that reads nothing fail, whatever else is sent" do
    %{conn: raw, control: control, server: server} = raw(config: [send_timeout_ms: 500])
    started = System.monotonic_time(:millisecond)
    ref = send_message(server, :default, :binary.copy("a", 3_000_000))
    {:ok, stream} = Quicx.accept_stream(raw)
    hold(stream)

    # Small messages on other lanes until then would be progress, but heartbeats aren't.
    heartbeats =
      Task.async(fn ->
        for _ <- 1..30 do
          Quicx.send(control, Record.encode(:frame, "heartbeat"))

          run(server, fn conn ->
            {:ok, conn} = QUIC.send_control(conn, "heartbeat")
            conn
          end)

          Process.sleep(20)
        end
      end)

    assert_receive {:server, {:send_failed, ^ref}}, 1500
    assert (System.monotonic_time(:millisecond) - started) in 500..1400
    Task.await(heartbeats)
  end

  for bytes <- [1_024, 8_192], wait <- [false, true] do
    @tag bytes: bytes, wait: wait
    test "a peer reading #{bytes} bytes at a time#{if wait, do: " while await/1 waits"}",
         %{bytes: bytes, wait: wait} do
      %{conn: raw, server: server} =
        raw(config: [send_timeout_ms: 500], options: [stream_window: 8_192])

      ref = send_message(server, :default, :binary.copy("a", 200_000))
      if wait, do: await(server)
      {:ok, stream} = Quicx.accept_stream(raw)
      hold(stream)

      # 5 KB within the time limit is too little, 40 KB is enough.
      for _ <- 1..14 do
        # Once the write has failed, there may be nothing left to read.
        if bytes == 8_192, do: read(stream, bytes), else: Quicx.recv(stream, bytes, 50)
        Process.sleep(100)
      end

      cond do
        bytes == 8_192 -> refute_received _
        wait -> assert_received {:awaited, _, [{:closed, :transport_closed}]}
        true -> assert_received {:server, {:send_failed, ^ref}}
      end
    end
  end

  test "a callback that takes longer than the time limit doesn't fail a write" do
    %{conn: raw, server: server} = raw(config: [send_timeout_ms: 200])
    ref = send_message(server, :default, :binary.copy("a", 3_000_000))
    {:ok, stream} = Quicx.accept_stream(raw)
    hold(stream)
    # The window is full by then.
    Process.sleep(100)

    run(server, fn conn ->
      Process.sleep(500)
      conn
    end)

    Process.sleep(450)
    read(stream, 3_000_000)
    assert_receive {:server, {:sent, ^ref}}, 1000
  end

  test "opens no more lanes than either side allows" do
    %{server: server} = raw(max_lanes: 16, config: [limits: [max_lanes: 2]])
    for n <- 1..5, do: send_message(server, files(n), "1")
    assert Enum.sort(call(server, &{Map.keys(&1.lanes), &1})) == [1, 2, :default]
  end

  test "frames that arrived before the peer closed are delivered in order, then its loss" do
    %{conn: raw, server: server} = raw()
    run(server, &Map.put(&1, :demand, false))

    default = [lane(0, ["1", "2"]), Record.encode(:sync, 2), Record.encode(:frame, "5")]
    # Finished, except for the last, whose message is cut off
    for {data, fin} <- [
          {default, true},
          {lane(1, ["3"], 2), true},
          {lane(2, ["4"], 2), true},
          {[lane(3, ["6"], 3), <<1, 100::32, "cut">>], false}
        ] do
      {:ok, stream} = Quicx.open_stream(raw, :uni)
      :ok = Quicx.send(stream, data, fin: fin)
      hold(stream)
    end

    Process.sleep(200)
    :ok = Quicx.close(raw)
    Process.sleep(200)
    ref = send_message(server, :default, "too late")
    run(server, &QUIC.next/1)

    frames = receive_frames(:server, 6)
    assert Enum.at(frames, 0) == "1"
    assert Enum.at(frames, 1) == "2"
    assert Enum.sort(Enum.slice(frames, 2, 2)) == ["3", "4"]
    assert Enum.slice(frames, 4, 2) == ["5", "6"]
    assert_receive {:server, {:send_failed, ^ref}}, 1000
    assert_receive {:server, {:closed, :transport_closed}}, 1000

    # Later messages don't report it again.
    quic = call(server, &{&1.quic, &1})
    send(server, {:nodewire_quic, quic, :wake})
    refute_receive {:server, _}, 100
  end

  test "a local close is reported after what had been read, without waiting for more" do
    %{conn: raw, server: server} = raw()
    run(server, &Map.put(&1, :demand, false))
    open(raw, lane(0, ["1", "2"]))
    Process.sleep(100)

    run(server, fn conn ->
      Quicx.close(conn.quic)
      {:ok, conn} = QUIC.send_control(conn, "heartbeat")
      QUIC.next(conn)
    end)

    assert receive_frames(:server, 2) == ["1", "2"]
    assert_receive {:server, {:closed, :transport_closed}}, 500
  end

  test "a loss is reported even if quicx never answers a read" do
    %{conn: raw, server: server} = raw()
    run(server, &Map.put(&1, :demand, false))
    :ok = Quicx.close(raw)
    Process.sleep(200)
    run(server, &QUIC.next(%{&1 | reads: MapSet.new([99])}))
    refute_receive {:server, _}, 500

    # Heartbeats go on meanwhile, and fail.
    for _ <- 1..20 do
      run(server, &elem(QUIC.send_control(&1, "heartbeat"), 1))
      Process.sleep(100)
    end

    assert_received {:server, {:closed, :transport_closed}}
  end

  test "a flood of messages can't prolong a close or a wait" do
    for action <- [&QUIC.close(&1, "close", 500), &QUIC.await/1] do
      %{server: server} = raw(max_lanes: 1, config: [send_timeout_ms: 500])
      first = send_message(server, files("a"), "1")
      assert_receive {:server, {:sent, ^first}}, 1000
      # Waits for a DONE that never comes.
      send_message(server, files("b"), "2")
      quic = call(server, &{&1.quic, &1})

      until = System.monotonic_time(:millisecond) + 2_000
      floods = for _ <- 1..4, do: Task.async(fn -> flood(server, quic, until) end)
      test = self()

      run(server, fn conn ->
        {elapsed, _} = :timer.tc(fn -> action.(conn) end, :millisecond)
        send(test, {:took, elapsed})
        conn
      end)

      assert_receive {:took, elapsed}, 10_000
      assert elapsed in 450..900
      Process.unlink(server)
      Process.exit(server, :kill)
      Task.await_many(floods)
    end
  end

  # Keeps messages of a kind that the adapter handles queued.
  defp flood(pid, quic, until) do
    case Process.info(pid, :message_queue_len) do
      {_, queued} when queued < 20_000 ->
        for _ <- 1..1_000, do: send(pid, {:nodewire_quic, quic, :wake})

      _ ->
        :ok
    end

    if System.monotonic_time(:millisecond) < until, do: flood(pid, quic, until)
  end

  describe "await/1" do
    test "waits for a DONE when nothing is being written" do
      %{conn: raw, control: control, server: server} = raw(max_lanes: 1)
      first = send_message(server, files("a"), "1")
      assert_receive {:server, {:sent, ^first}}, 1000
      # Lane 1 is finished to make room, so this isn't written yet.
      second = send_message(server, files("b"), "2")
      assert call(server, &{&1.writes, &1}) == %{}

      await(server)
      refute_receive {:awaited, _, _}, 200
      :ok = Quicx.send(control, Record.encode(:done, 1))
      assert_receive {:awaited, _, [{:sent, ^second}]}, 1000
      assert Quicx.close_reason(raw) == {:ok, nil}
    end

    test "opens a lane once the peer allows another stream" do
      %{conn: raw, server: server} = raw(options: [max_uni_streams: 2])
      first = send_message(server, files("a"), "1")
      assert_receive {:server, {:sent, ^first}}, 1000
      # The default lane has the other stream.
      second = send_message(server, files("b"), "2")
      assert call(server, &{Map.keys(&1.unopened), &1}) == [2]

      await(server)
      refute_receive {:awaited, _, _}, 200
      # The default lane is still empty.
      {:ok, %{id: 3}} = Quicx.accept_stream(raw)
      {:ok, stream} = Quicx.accept_stream(raw)
      # Its credit returns once the idle lane has been read to the end.
      read_to_end(stream)
      assert_receive {:awaited, _, [{:sent, ^second}]}, 1000
    end

    test "doesn't count heartbeats or timers as progress" do
      %{control: control, server: server} =
        raw(max_lanes: 1, config: [send_timeout_ms: 400], options: [max_uni_streams: 2])

      first = send_message(server, files("a"), "1")
      assert_receive {:server, {:sent, ^first}}, 1000
      send_message(server, files("b"), "2")

      await(server)

      for _ <- 1..20 do
        :ok = Quicx.send(control, Record.encode(:frame, "heartbeat"))
        Process.sleep(50)
      end

      # Before the heartbeats ended
      assert_received {:awaited, elapsed, events}
      assert elapsed in 350..950
      # Only one frame was asked for.
      assert events == [{:frame, "heartbeat"}, {:closed, :transport_closed}]
    end

    test "holds a heartbeat back unless a frame was asked for" do
      %{control: control, server: server} = raw(max_lanes: 1)
      first = send_message(server, files("a"), "1")
      assert_receive {:server, {:sent, ^first}}, 1000
      second = send_message(server, files("b"), "2")

      run(server, &%{&1 | demand: false})
      await(server)
      heartbeat = Record.encode(:frame, "heartbeat")
      :ok = Quicx.send(control, [heartbeat, heartbeat, Record.encode(:done, 1)])
      assert_receive {:awaited, _, [{:sent, ^second}]}, 1000
      assert receive_frames(:server, 1) == ["heartbeat"]
    end

    test "gives up when no stream becomes available" do
      %{server: server} = raw(config: [send_timeout_ms: 400], options: [max_uni_streams: 2])
      first = send_message(server, files("a"), "1")
      assert_receive {:server, {:sent, ^first}}, 1000
      send_message(server, files("b"), "2")

      await(server)
      assert_receive {:awaited, elapsed, [{:closed, :transport_closed}]}, 2000
      assert elapsed in 350..1500
    end

    test "each written piece counts as progress" do
      %{conn: raw, server: server} =
        raw(config: [send_timeout_ms: 300], options: [stream_window: 65_536])

      ref = send_message(server, :default, :binary.copy("a", 2_000_000))
      await(server)
      {:ok, stream} = Quicx.accept_stream(raw)
      hold(stream)

      for _ <- 1..16 do
        read(stream, 125_000)
        Process.sleep(50)
      end

      assert_receive {:awaited, elapsed, [{:sent, ^ref}]}, 1000
      assert elapsed > 400
    end

    test "returns what has already happened" do
      %{conn: raw, server: server} = raw()

      run(server, fn conn ->
        Quicx.close(conn.quic)
        {:pending, conn} = QUIC.send_message(conn, :default, make_ref(), "1")
        conn
      end)

      await(server)
      assert_receive {:awaited, elapsed, [{:send_failed, _}, {:closed, :transport_closed}]}, 1000
      assert elapsed < 100
      Quicx.close(raw)
    end
  end

  test "a graceful close writes everything, with lanes still waiting for the peer" do
    {client, _} = pair()

    run(client, fn conn ->
      conn =
        for n <- 1..60, reduce: conn do
          conn ->
            {:pending, conn} = QUIC.send_message(conn, files(n), make_ref(), "#{n}")
            conn
        end

      # The peer doesn't know CLOSE here, so it never closes.
      :ok = QUIC.close(conn, "close", 1_000)
      conn
    end)

    frames = receive_frames(:server, 61)
    assert List.last(frames) == "close"
    assert_receive {:server, {:closed, :transport_closed}}, 2000
  end

  test "finishing writes everything too, and returns once it has arrived" do
    {client, _} = pair()
    test = self()

    run(client, fn conn ->
      conn =
        for n <- 1..60, reduce: conn do
          conn ->
            {:pending, conn} = QUIC.send_message(conn, files(n), make_ref(), "#{n}")
            conn
        end

      {elapsed, :ok} = :timer.tc(fn -> QUIC.close(conn, :finish, 5_000) end, :millisecond)
      send(test, {:closed_after, elapsed})
      conn
    end)

    frames = receive_frames(:server, 60)
    assert Enum.sort(frames) == Enum.sort(for n <- 1..60, do: "#{n}")
    assert_receive {:server, {:closed, :transport_closed}}, 2000
    assert_receive {:closed_after, elapsed}, 1000
    assert elapsed < 4_000
  end

  test "keys and messages stay out of inspect" do
    {client, _} = pair()

    shown =
      call(client, fn conn ->
        {:pending, conn} = QUIC.send_message(conn, files("KEY-SENTINEL"), make_ref(), "SENTINEL")
        {inspect(%{conn | buffer: "SENTINEL", events: [{:frame, "SENTINEL"}]}), conn}
      end)

    refute shown =~ "SENTINEL"
  end
end
