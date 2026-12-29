defmodule NodeWire.Transport.QUIC.Record do
  @moduledoc false

  @type type :: :frame | :preface | :lane | :sync | :done
  @type value :: binary() | non_neg_integer() | {non_neg_integer(), non_neg_integer()}

  @spec encode(type(), value()) :: iodata()
  def encode(:frame, frame), do: [<<1, byte_size(frame)::32>>, frame]
  def encode(:preface, max_lanes), do: <<2, 6::32, "NWQ", 1, max_lanes::16>>
  def encode(:lane, {number, barrier}), do: <<3, 16::32, number::64, barrier::64>>
  def encode(:sync, opened), do: <<4, 8::32, opened::64>>
  def encode(:done, number), do: <<5, 8::32, number::64>>

  @spec header(binary()) ::
          {:ok, type(), non_neg_integer(), binary()} | :more | {:error, :invalid_frame}
  def header(<<1, length::32, rest::binary>>), do: {:ok, :frame, length, rest}
  def header(<<2, 6::32, rest::binary>>), do: {:ok, :preface, 6, rest}
  def header(<<3, 16::32, rest::binary>>), do: {:ok, :lane, 16, rest}
  def header(<<4, 8::32, rest::binary>>), do: {:ok, :sync, 8, rest}
  def header(<<5, 8::32, rest::binary>>), do: {:ok, :done, 8, rest}
  def header(data) when byte_size(data) < 5, do: :more
  def header(_), do: {:error, :invalid_frame}

  @spec body(type(), binary()) :: {:ok, value()} | {:error, :invalid_frame}
  def body(:frame, frame), do: {:ok, frame}
  def body(:preface, <<"NWQ", 1, max_lanes::16>>) when max_lanes > 0, do: {:ok, max_lanes}
  def body(:lane, <<number::64, barrier::64>>), do: {:ok, {number, barrier}}
  def body(:sync, <<opened::64>>), do: {:ok, opened}
  def body(:done, <<number::64>>), do: {:ok, number}
  def body(_, _), do: {:error, :invalid_frame}
end
