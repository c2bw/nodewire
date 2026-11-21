defmodule NodeWire.JSON do
  @moduledoc false
  def encode(value), do: :json.encode(value) |> IO.iodata_to_binary()

  def decode(data, max_bytes \\ 16_777_208) do
    try do
      true = is_binary(data) and byte_size(data) <= max_bytes and String.valid?(data)

      start = fn {depth, _} ->
        if depth >= 8, do: throw(:invalid_json)
        {depth + 1, %{}}
      end

      callbacks = %{
        object_start: start,
        object_push: fn k, v, {d, m} ->
          if Map.has_key?(m, k) or map_size(m) >= 1024, do: throw(:invalid_json)
          {d, Map.put(m, k, v)}
        end,
        object_finish: fn {_, m}, old -> {m, old} end,
        array_start: fn {d, _} ->
          if d >= 8, do: throw(:invalid_json)
          {d + 1, []}
        end,
        array_push: fn v, {d, l} ->
          if length(l) >= 1024, do: throw(:invalid_json)
          {d, [v | l]}
        end,
        array_finish: fn {_, l}, old -> {Enum.reverse(l), old} end
      }

      {value, _, rest} = :json.decode(data, {0, nil}, callbacks)
      true = String.trim(rest) == ""
      {:ok, value}
    rescue
      _ -> {:error, :invalid_json}
    catch
      _ -> {:error, :invalid_json}
    end
  end
end
