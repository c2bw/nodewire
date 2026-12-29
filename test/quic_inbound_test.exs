defmodule NodeWire.QuicInboundTest do
  use ExUnit.Case, async: true
  alias NodeWire.Transport.QUIC.{Inbound, Record}

  defp bytes(records),
    do: IO.iodata_to_binary(for {type, value} <- records, do: Record.encode(type, value))

  defp new(options \\ []) do
    Inbound.new(
      options[:max_lanes] || 16,
      options[:max_receive_bytes] || 1_000,
      options[:max_packet_bytes] || 1_000
    )
  end

  defp data(s, id, records) when is_list(records), do: data(s, id, bytes(records))

  defp data(s, id, data) do
    {:ok, commands, s} = Inbound.data(s, id, data)
    {commands, s}
  end

  defp finished(s, id) do
    {:ok, commands, s} = Inbound.finished(s, id)
    {commands, s}
  end

  defp open(s, id, records) do
    {[{:read, ^id}], s} = Inbound.opened(s, id)
    data(s, id, records)
  end

  defp allowed(options \\ []) do
    {[], s} = Inbound.allow(new(options))
    s
  end

  # Pops until nothing is ready.
  defp pop_all(s, frames \\ [], commands \\ []) do
    case Inbound.pop(s) do
      {:frame, frame, more, s} -> pop_all(s, [frame | frames], commands ++ more)
      {:empty, s} -> {Enum.reverse(frames), commands, s}
    end
  end

  test "frames split anywhere are reassembled" do
    {[{:read, :d}], s} = Inbound.opened(new(), :d)

    s =
      for <<byte <- bytes(lane: {0, 0}, frame: "one", frame: "", frame: "three")>>, reduce: s do
        s -> s |> data(:d, <<byte>>) |> elem(1)
      end

    assert {["one", "", "three"], [{:read, :d}], s} = pop_all(s)
    assert Inbound.buffered_bytes(s) == 0
  end

  test "a stream is read again only once its complete frames have popped" do
    {commands, s} = open(new(), :d, lane: {0, 0}, frame: "1", frame: "2")
    assert commands == []
    assert {:frame, "1", [], s} = Inbound.pop(s)
    assert {:frame, "2", [{:read, :d}], s} = Inbound.pop(s)
    assert {:empty, s} = Inbound.pop(s)
    assert {[], _} = Inbound.allow(s)
  end

  test "lanes wait until allowed" do
    {commands, s} = open(new(), :a, lane: {1, 0})
    assert commands == []
    assert {[{:read, :a}], s} = Inbound.allow(s)
    assert {[], s} = data(s, :a, frame: "a")
    assert {:frame, "a", [{:read, :a}], _} = Inbound.pop(s)
  end

  test "a frame that came with a lane's header waits until allowed" do
    {[], s} = open(new(), :a, lane: {1, 0}, frame: "a")
    assert {:empty, s} = Inbound.pop(s)
    assert {[], s} = Inbound.allow(s)
    assert {:frame, "a", _, _} = Inbound.pop(s)
  end

  test "lanes wait for the barrier" do
    {[], s} = open(allowed(), :a, lane: {1, 2}, frame: "a")
    {[], s} = open(s, :d, lane: {0, 0}, frame: "1", frame: "2")
    assert {:frame, "1", [], s} = Inbound.pop(s)
    assert {:frame, "2", [{:read, :d}], s} = Inbound.pop(s)
    assert {:frame, "a", [{:read, :a}], _} = Inbound.pop(s)
  end

  test "SYNC holds the default lane until lanes end" do
    {[], s} = open(allowed(), :d, lane: {0, 0}, sync: 1, frame: "after")
    assert {:empty, s} = Inbound.pop(s)
    {[], s} = open(s, :a, lane: {1, 0}, frame: "a1", frame: "a2")
    {[], s} = finished(s, :a)
    assert {:frame, "a1", [], s} = Inbound.pop(s)
    assert {:frame, "a2", [{:done, 1}], s} = Inbound.pop(s)
    assert {:frame, "after", [{:read, :d}], _} = Inbound.pop(s)
  end

  test "SYNC waits for lanes that haven't arrived" do
    {[], s} = open(allowed(), :d, lane: {0, 0}, sync: 2)
    {[{:read, :b}], s} = open(s, :b, lane: {2, 0})
    assert {[{:done, 2}], s} = finished(s, :b)
    {[{:read, :a}], s} = open(s, :a, lane: {1, 0})
    assert {commands, _} = finished(s, :a)
    assert Enum.sort(commands) == [{:done, 1}, {:read, :d}]
  end

  test "SYNC opens lanes before ready" do
    {[], s} = open(new(), :a, lane: {1, 0})
    {[], s} = open(s, :b, lane: {2, 0})
    assert {[{:read, :a}], s} = open(s, :d, lane: {0, 0}, sync: 1)
    assert {commands, _} = finished(s, :a)
    assert Enum.sort(commands) == [{:done, 1}, {:read, :d}]
  end

  test "each SYNC opens and waits for the lanes up to its number" do
    {[], s} = open(new(), :a, lane: {1, 0}, frame: "a1")
    {[], s} = open(s, :b, lane: {2, 0}, frame: "b")
    {[], s} = open(s, :d, lane: {0, 0}, sync: 1, frame: "1", sync: 2, frame: "2")
    assert {["a1"], [{:read, :a}], s} = pop_all(s)
    {[], s} = data(s, :a, frame: "a2")
    assert {["a2"], [{:read, :a}], s} = pop_all(s)
    assert {[{:done, 1}], s} = finished(s, :a)
    assert {["1", "b"], [{:read, :b}], s} = pop_all(s)
    assert {[{:done, 2}], s} = finished(s, :b)
    assert {["2"], [{:read, :d}], _} = pop_all(s)
  end

  test "SYNC takes effect only after the frames before it" do
    {[], s} = open(new(), :a, lane: {1, 0})
    {[], s} = open(s, :d, lane: {0, 0}, frame: "1", sync: 1)
    assert {:frame, "1", [{:read, :a}], _} = Inbound.pop(s)
  end

  test "DONE follows the last frame" do
    {[], s} = open(allowed(), :a, lane: {1, 0}, frame: "a")
    {[], s} = finished(s, :a)
    assert {:frame, "a", [{:done, 1}], _} = Inbound.pop(s)

    {[], s} = open(allowed(), :a, lane: {1, 0}, frame: "a")
    assert {:frame, "a", [{:read, :a}], s} = Inbound.pop(s)
    assert {[{:done, 1}], _} = finished(s, :a)
  end

  test "ready lanes take turns" do
    {[], s} = open(allowed(), :a, lane: {1, 0}, frame: "a1", frame: "a2", frame: "a3")
    {[], s} = open(s, :b, lane: {2, 0}, frame: "b1", frame: "b2", frame: "b3")
    assert {["a1", "b1", "a2", "b2", "a3", "b3"], _, _} = pop_all(s)
  end

  test "the default lane isn't held up by the budget" do
    [size, chunk] = [100_000, 65_536]
    s = allowed(max_receive_bytes: size, max_packet_bytes: size)
    {[{:read, :a}], s} = open(s, :a, bytes(lane: {1, 0}) <> <<1, size::32>>)

    message = :binary.copy("d", size)
    <<first::binary-size(^chunk), rest::binary>> = bytes(lane: {0, 0}, frame: message)
    assert {[{:read, :d}], s} = open(s, :d, first)
    assert {[], s} = data(s, :d, rest)
    assert {:frame, ^message, [{:read, :d}], s} = Inbound.pop(s)

    # Popping it gives no budget to the other lanes.
    assert {[], _} = open(s, :b, bytes(lane: {2, 0}) <> <<1, 1::32>>)
  end

  describe "the budget" do
    setup do
      %{
        s: allowed(max_receive_bytes: 100, max_packet_bytes: 100),
        half: String.duplicate("x", 40),
        header: <<1, 80::32>>
      }
    end

    test "limits incomplete messages", %{s: s, half: half, header: header} do
      {[{:read, :a}], s} = open(s, :a, bytes(lane: {1, 0}) <> header)
      {[], s} = open(s, :b, bytes(lane: {2, 0}) <> header)
      assert {[{:read, :a}], s} = data(s, :a, half)
      assert {[], s} = data(s, :a, half)
      assert Inbound.buffered_bytes(s) == 80

      assert {:frame, _, commands, s} = Inbound.pop(s)
      assert Enum.sort(commands) == [{:read, :a}, {:read, :b}]
      assert Inbound.buffered_bytes(s) == 0
    end

    test "is given in the order lanes asked", %{s: s, half: half, header: header} do
      {[{:read, :a}], s} = open(s, :a, bytes(lane: {1, 0}) <> header)
      {[], s} = open(s, :b, bytes(lane: {2, 0}) <> header)
      # Would fit beside a's, but b asked first.
      {[], s} = open(s, :c, bytes(lane: {3, 0}) <> <<1, 15::32>>)
      {[], s} = data(s, :a, half <> half)
      assert {:frame, _, commands, _} = Inbound.pop(s)
      assert Enum.sort(commands) == [{:read, :a}, {:read, :b}, {:read, :c}]
    end

    test "doesn't hold back messages that are already complete", %{s: s, header: header} do
      {[{:read, :a}], s} = open(s, :a, bytes(lane: {1, 0}) <> header)
      {[], s} = open(s, :b, lane: {2, 0}, frame: String.duplicate("b", 50))
      assert {:frame, _, [{:read, :b}], _} = Inbound.pop(s)
    end

    test "isn't taken by a lane that can't be read yet", %{s: s, header: header} do
      {[], s} = open(s, :d, bytes(lane: {0, 0}, sync: 1) <> header)
      {[], s} = open(s, :b, bytes(lane: {2, 1}) <> header)
      assert {[{:read, :a}], _} = open(s, :a, bytes(lane: {1, 0}) <> header)
    end

    test "covers every lane but the default one, which holds one message more" do
      [size, chunk] = [100_000, 65_536]
      header = <<1, size::32>>
      s = allowed(max_receive_bytes: size, max_packet_bytes: size)

      {[{:read, :a}], s} = open(s, :a, bytes(lane: {1, 0}) <> header)
      {[{:read, :a}], s} = data(s, :a, :binary.copy("a", size - 1))
      {[{:read, :d}], s} = open(s, :d, bytes(lane: {0, 0}) <> header)
      {[{:read, :d}], s} = data(s, :d, :binary.copy("d", size - 1))
      {[], s} = open(s, :b, bytes(lane: {2, 0}) <> header <> :binary.copy("b", chunk - 26))
      assert Inbound.buffered_bytes(s) == 2 * (size - 1) + chunk - 26

      # The last byte of each message comes with a chunk's worth of the next.
      next = header <> :binary.copy("n", chunk - 6)
      {[], s} = data(s, :a, "a" <> next)
      {[], s} = data(s, :d, "d" <> next)
      assert Inbound.buffered_bytes(s) <= 2 * size + 3 * chunk
    end
  end

  test "invalid input is refused" do
    invalid = {:error, :invalid_frame}

    first = fn s, data ->
      {_, s} = Inbound.opened(s, :x)
      Inbound.data(s, :x, data)
    end

    # Longer than max_packet_bytes, even behind a complete frame
    long = bytes(lane: {0, 0}, frame: "ok") <> <<1, 1_001::32>>
    assert first.(new(), long) == invalid

    # Duplicate lanes: open, ended, and the default one
    {_, s} = open(allowed(), :a, lane: {1, 0})
    assert first.(s, bytes(lane: {1, 0})) == invalid
    {[{:done, 1}], s} = finished(s, :a)
    assert first.(s, bytes(lane: {1, 0})) == invalid
    {_, s} = open(new(), :d, lane: {0, 0})
    assert first.(s, bytes(lane: {0, 0})) == invalid

    # Too many unfinished lanes. Lane 3 means 1 and 2 were opened too.
    {_, s} = open(new(max_lanes: 2), :a, lane: {1, 0})
    {_, s} = open(s, :b, lane: {2, 0})
    assert first.(s, bytes(lane: {3, 0})) == invalid
    assert first.(new(max_lanes: 2), bytes(lane: {3, 0})) == invalid

    # The first record, and only the first, must be :lane
    assert first.(new(), bytes(frame: "x")) == invalid
    assert first.(new(), bytes(lane: {1, 0}, lane: {2, 0})) == invalid

    # The default lane can't wait for itself
    assert first.(new(), bytes(lane: {0, 1})) == invalid

    # Records that belong on other streams, and unknown ones
    assert first.(new(), bytes(lane: {1, 0}, sync: 1)) == invalid
    assert first.(new(), bytes(lane: {0, 0}, done: 1)) == invalid
    assert first.(new(), bytes(lane: {0, 0}, preface: 16)) == invalid
    assert first.(new(), bytes(lane: {0, 0}) <> <<9, 0::32>>) == invalid

    # Ending inside a record, or before the first
    for data <-
          ["", <<3, 16::32, 0>>, bytes(lane: {1, 0}) <> <<1>>] ++
            [bytes(lane: {1, 0}, frame: "ok") <> <<1, 5::32, "abc">>] do
      {_, s} = open(allowed(), :x, data)
      assert Inbound.finished(s, :x) == invalid
    end
  end

  test "inspecting it hides messages" do
    {_, s} = open(new(), :d, lane: {0, 0}, frame: "secret")
    refute inspect(s, limit: :infinity) =~ "secret"
  end
end
