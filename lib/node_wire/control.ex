defmodule NodeWire.Control do
  @moduledoc false
  alias NodeWire.Protocol, as: P
  @codes %{hello: 1, accept: 2, reject: 3, heartbeat: 4, close: 5}
  @reject ~w(invalid_handshake incompatible_protocol missing_capabilities authentication_failed duplicate_identity server_busy handshake_timeout internal_error)
  @close ~w(normal server_shutdown client_shutdown readiness_timeout heartbeat_timeout protocol_error)
  def encode(:heartbeat, nil), do: NodeWire.Wire.encode(1, 4, <<>>)

  def encode(type, map) do
    if valid?(type, map),
      do: NodeWire.Wire.encode(1, Map.fetch!(@codes, type), NodeWire.JSON.encode(map)),
      else: raise(ArgumentError, "invalid control")
  end

  def decode(frame, limit \\ 16_384) do
    with {:ok, 1, code, payload} <- NodeWire.Wire.decode(frame, limit),
         {type, ^code} <- Enum.find(@codes, fn {_, v} -> v == code end) do
      if type == :heartbeat do
        if payload == <<>>, do: {:ok, type, nil}, else: {:error, :malformed_control}
      else
        with {:ok, map} <- NodeWire.JSON.decode(payload, limit - 8),
             true <- valid?(type, map) do
          {:ok, type, map}
        else
          _ -> {:error, :malformed_control}
        end
      end
    else
      _ -> {:error, :malformed_control}
    end
  end

  def valid?(:hello, m) when is_map(m) do
    keys?(m, ~w(protocol offers required_capabilities credentials)) and
      P.identifier?(m["protocol"], 128) and P.capabilities?(m["required_capabilities"]) and
      credentials?(m["credentials"]) and offers?(m["offers"])
  end

  def valid?(:accept, m) when is_map(m) do
    keys?(m, ~w(protocol version codec capabilities identity)) and
      P.identifier?(m["protocol"], 128) and offer?(Map.take(m, ~w(version codec capabilities))) and
      identity?(m["identity"])
  end

  def valid?(:reject, m) when is_map(m), do: keys?(m, ["code"]) and m["code"] in @reject
  def valid?(:close, m) when is_map(m), do: keys?(m, ["reason"]) and m["reason"] in @close
  def valid?(_, _), do: false
  def identity?(s), do: is_binary(s) and byte_size(s) in 1..128 and String.valid?(s)
  defp keys?(m, keys), do: Enum.sort(Map.keys(m)) == Enum.sort(keys)

  defp credentials?(m) when is_map(m),
    do:
      map_size(m) <= 16 and
        Enum.all?(m, fn {k, v} ->
          is_binary(k) and byte_size(k) in 1..64 and is_binary(v) and byte_size(v) <= 1024
        end) and byte_size(NodeWire.JSON.encode(m)) <= 4096

  defp credentials?(_), do: false

  defp offers?(l) when is_list(l),
    do:
      length(l) in 1..8 and Enum.all?(l, &offer?/1) and
        length(Enum.uniq_by(l, & &1["version"])) == length(l)

  defp offers?(_), do: false

  defp offer?(m) when is_map(m),
    do:
      keys?(m, ~w(version codec capabilities)) and m["version"] in 1..65535 and
        m["codec"] in ["erlang-term.v1", "json.v1"] and P.capabilities?(m["capabilities"])

  defp offer?(_), do: false

  def decode_close_reason(reason) do
    Enum.find(
      [
        :normal,
        :server_shutdown,
        :client_shutdown,
        :readiness_timeout,
        :heartbeat_timeout,
        :protocol_error
      ],
      :protocol_error,
      &(Atom.to_string(&1) == reason)
    )
  end

  def close_reason(r), do: if(to_string(r) in @close, do: to_string(r), else: "protocol_error")
end
