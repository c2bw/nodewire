defmodule NodeWire.Wire do
  @moduledoc false
  def encode(kind, code, payload) when kind in [1, 2] and code in 1..65535 and is_binary(payload),
    do: <<"NW", 1, kind, code::16, 0::16, payload::binary>>

  # A call is an application message with a number, which its reply or refusal repeats.
  @kinds %{call: 3, reply: 4, refusal: 5}

  # What a refusal's code can mean
  @not_supported 1

  def number(<<"NW", 1, 2, code::16, 0::16, payload::binary>>, kind, number),
    do: <<"NW", 1, Map.fetch!(@kinds, kind), code::16, 0::16, number::64, payload::binary>>

  def refusal(number),
    do: <<"NW", 1, Map.fetch!(@kinds, :refusal), @not_supported::16, 0::16, number::64>>

  def decode(frame, limit) when is_binary(frame) and byte_size(frame) <= limit,
    do: decode(frame)

  def decode(_, _), do: {:error, :invalid_frame}

  def decode(frame) do
    case frame do
      <<"NW", 1, kind, code::16, 0::16, payload::binary>> when kind in [1, 2] and code > 0 ->
        if kind == 1 and code not in 1..5,
          do: {:error, :invalid_frame},
          else: {:ok, kind, code, payload}

      <<"NW", 1, kind, code::16, 0::16, number::64, payload::binary>>
      when kind in 3..5 and code > 0 ->
        {:ok, kind, code, {number, payload}}

      _ ->
        {:error, :invalid_frame}
    end
  end
end
