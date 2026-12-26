defmodule NodeWire.Wire do
  @moduledoc false
  def encode(kind, code, payload) when kind in [1, 2] and code in 1..65535 and is_binary(payload),
    do: <<"NW", 1, kind, code::16, 0::16, payload::binary>>

  def decode(frame, limit) when is_binary(frame) and byte_size(frame) <= limit,
    do: decode(frame)

  def decode(_, _), do: {:error, :invalid_frame}

  def decode(frame) do
    case frame do
      <<"NW", 1, kind, code::16, 0::16, payload::binary>> when kind in [1, 2] and code > 0 ->
        if kind == 1 and code not in 1..5,
          do: {:error, :invalid_frame},
          else: {:ok, kind, code, payload}

      _ ->
        {:error, :invalid_frame}
    end
  end
end
