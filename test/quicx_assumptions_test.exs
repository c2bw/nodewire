defmodule NodeWire.QuicxAssumptionsTest do
  use ExUnit.Case

  @mebibyte 1_048_576

  test "an unread stream leaves the others flowing" do
    windows = [stream_window: 65_536, connection_window: @mebibyte]
    {client, server} = connect(windows, windows)

    {:ok, a} = Quicx.open_stream(client, :uni)
    data = :binary.copy("a", @mebibyte)
    {:ok, write} = Quicx.send_async(a, data, fin: true, timeout: 10_000)
    {:ok, unread} = Quicx.accept_stream(server)

    echo =
      Task.async(fn ->
        {:ok, b} = Quicx.accept_stream(server)
        for _ <- 1..100, do: :ok = Quicx.send(b, read(b, 64))
        # Exiting with the stream unfinished would reset it and lose the last replies.
        :ok = Quicx.finish(b)
      end)

    started = System.monotonic_time(:millisecond)
    {:ok, b} = Quicx.open_stream(client, :bidi)

    for n <- 1..100 do
      message = <<n::512>>
      :ok = Quicx.send(b, message)
      assert read(b, 64) == message
    end

    Task.await(echo)
    elapsed = System.monotonic_time(:millisecond) - started
    refute_receive {:quicx_reply, ^write, _}, max(300 - elapsed, 0)

    assert read_to_eof(unread) == data
    assert_receive {:quicx_reply, ^write, :ok}, 5_000
  end

  test "opening without credit returns at once" do
    {client, server} = connect([max_uni_streams: 1], [])

    {:ok, first} = Quicx.open_stream(client, :uni, 0)

    {microseconds, result} = :timer.tc(fn -> Quicx.open_stream(client, :uni, 0) end)
    assert result == {:error, :timeout}
    assert microseconds < 50_000

    :ok = Quicx.send(first, "done", fin: true)
    {:ok, accepted} = Quicx.accept_stream(server)
    assert read_to_eof(accepted) == "done"

    assert {:ok, _} = open_until(client, System.monotonic_time(:millisecond) + 2_000)
  end

  test "data arrives when the closer waits" do
    {client, server} = connect([], [])
    data = :crypto.strong_rand_bytes(@mebibyte)

    reader =
      Task.async(fn ->
        {:ok, stream} = Quicx.accept_stream(server)
        # Nothing is read until the closer has handed everything over.
        receive do: (:sent -> :ok)
        received = read_to_eof(stream)
        :ok = Quicx.close(server)
        received
      end)

    {:ok, stream} = Quicx.open_stream(client, :uni)
    :ok = Quicx.send(stream, data, fin: true)
    send(reader.pid, :sent)

    assert {:ok, {:peer_closed, 0, ""}} = Quicx.wait_closed(client, 5_000)
    assert Task.await(reader) == data
  end

  test "connection and control stream can move between processes" do
    {listener, port} = listen([])
    test = self()

    {acceptor, monitor} =
      spawn_monitor(fn ->
        {:ok, server} = Quicx.accept(listener)
        :ok = Quicx.controlling_process(server, test)
        send(test, {:accepted, server})
      end)

    client = dial(port, [])
    {:ok, control} = Quicx.open_stream(client, :bidi)
    :ok = Quicx.send(control, "ping")

    assert_receive {:accepted, server}, 5_000
    assert_receive {:DOWN, ^monitor, :process, ^acceptor, :normal}

    {:ok, stream} = Quicx.accept_stream(server)
    assert read(stream, 4) == "ping"
    :ok = Quicx.send(stream, "pong")
    assert read(control, 4) == "pong"
    # An unfinished stream is reset once its handle is unused, so hold it until here.
    :ok = Quicx.finish(stream)
    assert Quicx.close_reason(server) == {:ok, nil}
  end

  defp listen(opts) do
    {:ok, listener} =
      Quicx.listen(
        0,
        [
          ip: "127.0.0.1",
          certfile: "test/fixtures/server.pem",
          keyfile: "test/fixtures/server.key",
          alpn: ["nodewire/1"]
        ] ++ opts
      )

    {:ok, {_, port}} = Quicx.sockname(listener)
    {listener, port}
  end

  defp dial(port, opts) do
    {:ok, client} =
      Quicx.connect(
        "localhost",
        port,
        [cacertfile: "test/fixtures/ca.pem", alpn: ["nodewire/1"]] ++ opts
      )

    client
  end

  defp connect(server_opts, client_opts) do
    {listener, port} = listen(server_opts)
    client = dial(port, client_opts)
    {:ok, server} = Quicx.accept(listener)
    {client, server}
  end

  defp read(_stream, 0), do: ""

  defp read(stream, size) do
    {:ok, chunk} = Quicx.recv(stream, size)
    chunk <> read(stream, size - byte_size(chunk))
  end

  defp read_to_eof(stream, acc \\ []) do
    case Quicx.recv(stream, 0) do
      {:ok, chunk} -> read_to_eof(stream, [acc, chunk])
      :eof -> IO.iodata_to_binary(acc)
    end
  end

  defp open_until(conn, deadline) do
    with {:error, :timeout} <- Quicx.open_stream(conn, :uni, 0),
         true <- System.monotonic_time(:millisecond) < deadline do
      Process.sleep(10)
      open_until(conn, deadline)
    end
  end
end
