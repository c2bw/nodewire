defmodule NodeWire.QuicRecordTest do
  use ExUnit.Case, async: true
  alias NodeWire.Transport.QUIC.Record

  defp bytes(type, value), do: IO.iodata_to_binary(Record.encode(type, value))

  test "every type survives a round trip" do
    for {type, value} <- [
          frame: "payload",
          frame: "",
          preface: 16,
          preface: 65_535,
          lane: {0, 0},
          lane: {7, 3},
          sync: 2,
          done: 5
        ] do
      assert {:ok, ^type, length, rest} = Record.header(bytes(type, value) <> "next")
      assert <<body::binary-size(^length), "next">> = rest
      assert Record.body(type, body) == {:ok, value}
    end
  end

  test "the bytes are fixed" do
    assert bytes(:frame, "abc") == <<1, 3::32, "abc">>
    assert bytes(:preface, 16) == <<2, 6::32, "NWQ", 1, 16::16>>
    assert bytes(:lane, {1, 3}) == <<3, 16::32, 1::64, 3::64>>
    assert bytes(:sync, 2) == <<4, 8::32, 2::64>>
    assert bytes(:done, 5) == <<5, 8::32, 5::64>>
  end

  test "a header needs five bytes" do
    header = binary_part(bytes(:done, 5), 0, 5)
    for size <- 0..4, do: assert(Record.header(binary_part(header, 0, size)) == :more)
    assert Record.header(header) == {:ok, :done, 8, ""}
  end

  test "a frame's length is known before its body arrives" do
    assert Record.header(<<1, 0xFFFFFFFF::32>>) == {:ok, :frame, 0xFFFFFFFF, ""}
  end

  test "unknown types and wrong lengths are refused" do
    assert Record.header(<<9, 0::32>>) == {:error, :invalid_frame}

    for {type, length} <- [{2, 5}, {3, 8}, {4, 7}, {4, 9}, {5, 0}] do
      assert Record.header(<<type, length::32>>) == {:error, :invalid_frame}
    end

    assert Record.body(:sync, <<0::56>>) == {:error, :invalid_frame}
    assert Record.body(:lane, <<1::64>>) == {:error, :invalid_frame}
  end

  test "a preface must match the protocol and allow a lane" do
    for body <- [<<"NWQ", 2, 16::16>>, <<"XXX", 1, 16::16>>, <<"NWQ", 1, 0::16>>] do
      assert Record.body(:preface, body) == {:error, :invalid_frame}
    end
  end
end
