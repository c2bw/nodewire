defmodule NodeWire.QuicHostileHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{"node" => s.node}, s}
  def authenticate(%{"node" => node}, _, s), do: {:ok, node, s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message(message, conn, s) do
    send(s.test, {:got, conn.role, conn.identity, message})
    {:noreply, s}
  end
end

defmodule NodeWire.QuicHostileTest do
  use ExUnit.Case
  alias NodeWire.{Client, Control, Negotiation, OrderedProtocol, Server, TestTLS, Wire}
  alias NodeWire.Transport.QUIC.{Inbound, Record}

  @names [:job, :chunk, :metric]
  @ca "test/fixtures/ca.pem"

  # A server with an honest client.
  defp start(extra \\ []) do
    files = [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
    transport = {:quic, [port: 0, options: files]}
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts(transport, extra))})

    port = Server.port(server)
    transport = {:quic, [host: "localhost", port: port, options: [cacertfile: @ca]]}
    beating = [heartbeat: [send_interval_ms: 200]]

    honest =
      start_supervised!({Client, TestTLS.client_opts(self(), port, opts(transport, beating))})

    assert_receive {:nodewire, :ready, %{identity: "honest"} = conn, nil}, 5_000
    %{server: server, honest: honest, conn: conn}
  end

  defp opts(transport, extra) do
    policy = %{incoming: @names, outgoing: @names, next: []}

    Keyword.merge(
      [
        protocols: [OrderedProtocol],
        handler: NodeWire.QuicHostileHandler,
        handler_args: %{test: self(), node: "honest"},
        phases: [initial: :ready, ready: :ready, states: %{ready: policy}],
        transport: transport
      ],
      extra
    )
  end

  # A raw client that has authenticated, and shown that the server takes its messages.
  defp hostile(%{server: server}, name \\ "hostile") do
    options = [cacertfile: @ca, alpn: ["nodewire/1"]]
    {:ok, quic} = Quicx.connect("localhost", Server.port(server), options)
    {:ok, control} = Quicx.open_stream(quic, :bidi)
    hello = Control.encode(:hello, Negotiation.hello([OrderedProtocol], [], %{"node" => name}))
    :ok = Quicx.send(control, [Record.encode(:preface, 16), Record.encode(:frame, hello)])
    assert_receive {:nodewire, :ready, %{identity: ^name} = conn, nil}, 5_000

    default = open(quic, [lane(0), job("first")])
    assert_receive {:got, :server, ^name, {:job, "first"}}, 5_000
    %{quic: quic, control: hold(control), default: default, conn: conn}
  end

  defp open(quic, data) do
    {:ok, stream} = Quicx.open_stream(quic, :uni)
    :ok = Quicx.send(stream, data)
    hold(stream)
  end

  # An unfinished stream is reset once its handle is unused.
  defp hold(stream) do
    on_exit(fn -> Quicx.close(stream) end)
    stream
  end

  defp lane(number, barrier \\ 0), do: Record.encode(:lane, {number, barrier})
  defp job(payload), do: message(1, payload)
  defp chunk(payload), do: message(2, payload)

  defp message(id, payload),
    do: Record.encode(:frame, Wire.encode(2, id, :erlang.term_to_binary(payload)))

  # The server closes the hostile connection, and nothing happens to the honest one.
  defp assert_closed(ctx, hostile, reason) do
    id = hostile.conn.id
    assert_receive {:nodewire, :disconnected, %{id: ^id}, ^reason}, 5_000
    assert {:ok, {:peer_closed, 0, ""}} = Quicx.wait_closed(hostile.quic, 5_000)
    assert_honest(ctx)
  end

  defp assert_honest(%{server: server, honest: honest, conn: %{id: id}}) do
    ref = make_ref()
    assert :ok = Client.send(honest, {:job, ref})
    assert_receive {:got, :server, "honest", {:job, ^ref}}, 5_000
    assert :ok = Server.send(server, "honest", {:chunk, ref}, key: "a")
    assert_receive {:got, :client, "honest", {:chunk, ^ref}}, 5_000
    assert {:ok, %{id: ^id}} = Server.connection(server, "honest")
  end

  test "more lanes than allowed" do
    ctx = start()
    hostile = hostile(ctx)

    for n <- 1..16 do
      open(hostile.quic, [lane(n), chunk(n)])
      assert_receive {:got, :server, "hostile", {:chunk, ^n}}, 5_000
    end

    open(hostile.quic, lane(17))
    assert_closed(ctx, hostile, :invalid_frame)

    # Lanes that are missing count too.
    hostile = hostile(ctx)
    open(hostile.quic, lane(17))
    assert_closed(ctx, hostile, :invalid_frame)
  end

  test "a record of 4 GB" do
    ctx = start()
    header = <<1, 4_294_967_295::32>>

    for attack <- [
          &Quicx.send(&1.control, header),
          &Quicx.send(&1.default, header),
          &open(&1.quic, [lane(1), header])
        ] do
      hostile = hostile(ctx)
      attack.(hostile)
      assert_closed(ctx, hostile, :invalid_frame)
    end
  end

  test "a repeated lane number" do
    ctx = start()
    hostile = hostile(ctx)
    open(hostile.quic, [lane(1), chunk("a")])
    assert_receive {:got, :server, "hostile", {:chunk, "a"}}, 5_000
    open(hostile.quic, [lane(1), chunk("b")])
    assert_closed(ctx, hostile, :invalid_frame)

    # The first one has ended.
    hostile = hostile(ctx)
    :ok = Quicx.finish(open(hostile.quic, [lane(1), chunk("a")]))
    read_until(hostile.control, IO.iodata_to_binary(Record.encode(:done, 1)))
    open(hostile.quic, [lane(1), chunk("b")])
    assert_closed(ctx, hostile, :invalid_frame)

    # A second default lane
    hostile = hostile(ctx)
    open(hostile.quic, [lane(0), job("b")])
    assert_closed(ctx, hostile, :invalid_frame)
    refute_received {:got, _, "hostile", {_, "b"}}
  end

  defp read_until(stream, expected, data \\ "") do
    unless String.ends_with?(data, expected) do
      assert {:ok, more} = Quicx.recv(stream, 0, 5_000)
      read_until(stream, expected, data <> more)
    end
  end

  test "DONE for a lane that was never opened" do
    ctx = start()
    hostile = hostile(ctx)
    :ok = Quicx.send(hostile.control, Record.encode(:done, 1))
    assert_closed(ctx, hostile, :invalid_frame)
  end

  test "DONE for a lane that is still open" do
    ctx = start()
    hostile = hostile(ctx)
    # More than the lane's window, so it stays open.
    data = :binary.copy("x", 3_000_000)
    sending = Task.async(fn -> Server.send(ctx.server, "hostile", {:chunk, data}, key: "a") end)
    # The default lane, then lane 1
    for _ <- 1..2 do
      assert {:ok, stream} = Quicx.accept_stream(hostile.quic, 5_000)
      hold(stream)
    end

    :ok = Quicx.send(hostile.control, Record.encode(:done, 1))
    assert_closed(ctx, hostile, :invalid_frame)
    assert Task.await(sending) == {:error, {:outcome_unknown, :connection_lost}}
  end

  test "a lane finished in the middle of a frame" do
    ctx = start()
    hostile = hostile(ctx)
    data = IO.iodata_to_binary(chunk("a"))
    stream = open(hostile.quic, [lane(1), binary_part(data, 0, byte_size(data) - 1)])
    :ok = Quicx.finish(stream)
    assert_closed(ctx, hostile, :invalid_frame)
  end

  test "an unknown record type" do
    ctx = start()

    for attack <- [
          &Quicx.send(&1.control, <<9, 0::32>>),
          &Quicx.send(&1.default, <<9, 0::32>>),
          &open(&1.quic, [lane(1), <<9, 0::32>>])
        ] do
      hostile = hostile(ctx)
      attack.(hostile)
      assert_closed(ctx, hostile, :invalid_frame)
    end
  end

  test "a reset lane" do
    ctx = start()
    hostile = hostile(ctx)
    stream = open(hostile.quic, [lane(1), chunk("a")])
    assert_receive {:got, :server, "hostile", {:chunk, "a"}}, 5_000
    :ok = Quicx.reset(stream, 1)
    assert_closed(ctx, hostile, :transport_closed)
  end

  test "an impossible SYNC costs bounded memory" do
    limits = [max_packet_bytes: 1_000_000, max_receive_bytes: 2_000_000]
    ctx = start(limits: limits, heartbeat: [receive_timeout_ms: 3_000])

    # Each writes far more than the server may hold.
    large = IO.iodata_to_binary(job(:binary.copy("x", 999_900)))
    many = :binary.copy(large, 20)
    tiny = :binary.copy(<<1, 0::32>>, 4_000_000)
    unfinished = binary_part(large, 0, byte_size(large) - 1)

    # What follows the SYNC, and the barrier and data of 16 lanes that it lets the server read
    attacks = [
      large: {many, nil},
      tiny: {tiny, nil},
      unfinished_lanes: {many, {0, unfinished}},
      tiny_lanes: {tiny, {1_000_000, tiny}}
    ]

    hostile =
      for {name, {default, lanes}} <- attacks do
        hostile = hostile(ctx, "#{name}")
        beating = spawn_link(fn -> beat(hostile.control) end)
        blocked = write(hostile.default, [Record.encode(:sync, 1000), default])

        for n <- 1..16,
            {barrier, data} <- List.wrap(lanes),
            do: hostile.quic |> open(lane(n, barrier)) |> write(data)

        {hostile, if(lanes, do: 17, else: 1), blocked, beating}
      end

    # Longer than the server waits for a heartbeat
    for _ <- 1..35 do
      Process.sleep(100)

      for {%{conn: %{owner: session}}, streams, _, _} <- hostile do
        inbound = :sys.get_state(session).link.inbound
        assert Inbound.buffered_bytes(inbound) <= 3_000_000 + streams * 65_536

        # Incomplete messages are held in binaries with room to grow. A stream's 64 KiB of
        # tiny records take about 1 MiB, or 2 MiB with garbage.
        assert memory(session) <= 2 * 3_000_000 + streams * 2_097_152
      end
    end

    for {%{conn: %{id: id, identity: name}}, _, blocked, _} <- hostile do
      assert {:ok, %{id: ^id}} = Server.connection(ctx.server, name)
      refute_received {:quicx_reply, ^blocked, _}
      refute_received {:got, :server, ^name, _}
    end

    assert_honest(ctx)

    # Only the heartbeats kept them open.
    for {_, _, _, beating} <- hostile, do: send(beating, :stop)
    for {hostile, _, _, _} <- hostile, do: assert_closed(ctx, hostile, :heartbeat_timeout)
  end

  # Sends heartbeats however busy the test is.
  defp beat(control) do
    Quicx.send(control, Record.encode(:frame, Control.encode(:heartbeat, nil)))

    receive do
      :stop -> :ok
    after
      200 -> beat(control)
    end
  end

  defp write(stream, data) do
    {:ok, ref} = Quicx.send_async(stream, data, timeout: 60_000)
    ref
  end

  # The process with every binary it refers to, at their allocated sizes
  defp memory(pid) do
    {:memory, heap} = Process.info(pid, :memory)
    {:binary, binaries} = Process.info(pid, :binary)
    heap + (binaries |> Enum.uniq_by(&elem(&1, 0)) |> Enum.sum_by(&elem(&1, 1)))
  end
end
