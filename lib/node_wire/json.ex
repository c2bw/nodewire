defmodule NodeWire.JSON do
  @moduledoc false
  @max_depth 8
  @max_entries 1024

  def encode(value), do: :json.encode(value, &encode_value/2) |> IO.iodata_to_binary()

  # OTP treats nil as an ordinary atom and would encode it as the string "nil".
  defp encode_value(nil, _), do: "null"
  defp encode_value(value, encoder), do: :json.encode_value(value, encoder)

  # Whether a peer's `decode/1` accepts the structure `encode/1` would produce.
  def encodable?(value), do: encodable?(value, 0)

  defp encodable?(value, depth) when is_list(value) do
    depth < @max_depth and length(value) <= @max_entries and
      Enum.all?(value, &encodable?(&1, depth + 1))
  end

  defp encodable?(value, depth) when is_map(value) do
    depth < @max_depth and map_size(value) <= @max_entries and
      unique_keys?(:maps.keys(value)) and
      Enum.all?(:maps.values(value), &encodable?(&1, depth + 1))
  end

  defp encodable?(_, _), do: true

  # Distinct atom, number and string keys can encode to the same JSON key.
  defp unique_keys?(keys) do
    Enum.all?(keys, &is_binary/1) or
      length(Enum.uniq_by(keys, &key/1)) == length(keys)
  end

  defp key(k) when is_atom(k), do: Atom.to_string(k)
  defp key(k) when is_integer(k), do: Integer.to_string(k)
  defp key(k) when is_float(k), do: :erlang.float_to_binary(k, [:short])
  defp key(k) when is_binary(k), do: k

  # Callers bound the frame size before decoding.
  def decode(data) do
    try do
      true = is_binary(data) and String.valid?(data)

      # Each open container is {depth, entries, items}. Counting entries here keeps
      # long arrays linear; length/1 on every push would make them quadratic.
      start = fn empty ->
        fn {depth, _, _} ->
          if depth >= @max_depth, do: throw(:invalid_json)
          {depth + 1, 0, empty}
        end
      end

      callbacks = %{
        null: nil,
        object_start: start.(%{}),
        object_push: fn k, v, {d, n, m} ->
          if n >= @max_entries or Map.has_key?(m, k), do: throw(:invalid_json)
          {d, n + 1, Map.put(m, k, v)}
        end,
        object_finish: fn {_, _, m}, old -> {m, old} end,
        array_start: start.([]),
        array_push: fn v, {d, n, l} ->
          if n >= @max_entries, do: throw(:invalid_json)
          {d, n + 1, [v | l]}
        end,
        array_finish: fn {_, _, l}, old -> {Enum.reverse(l), old} end
      }

      {value, _, rest} = :json.decode(data, {0, 0, nil}, callbacks)
      true = String.trim(rest) == ""
      {:ok, value}
    rescue
      _ -> {:error, :invalid_json}
    catch
      _ -> {:error, :invalid_json}
    end
  end
end
