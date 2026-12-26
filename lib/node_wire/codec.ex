defmodule NodeWire.Codec do
  @moduledoc false
  def name(:erlang_term), do: "erlang-term.v1"
  def name(:json), do: "json.v1"

  def encode(codec, value) do
    try do
      case codec do
        :erlang_term ->
          {:ok, :erlang.term_to_binary(value)}

        :json ->
          if NodeWire.JSON.encodable?(value),
            do: {:ok, NodeWire.JSON.encode(value)},
            else: {:error, :invalid_payload}
      end
    rescue
      _ -> {:error, :invalid_payload}
    end
  end

  def decode(:json, data), do: NodeWire.JSON.decode(data)
  def decode(:erlang_term, <<131, 80, _::binary>>), do: {:error, :compressed_term}

  def decode(:erlang_term, data) do
    try do
      {term, used} = :erlang.binary_to_term(data, [:safe, :used])
      if used == byte_size(data), do: {:ok, term}, else: {:error, :invalid_payload}
    rescue
      _ -> {:error, :invalid_payload}
    end
  end
end
