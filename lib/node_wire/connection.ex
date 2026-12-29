defmodule NodeWire.Connection do
  @moduledoc "Sends notifications from other processes to one specific connection."

  @doc """
  Queues a message for `c:NodeWire.Handler.handle_info/3` on this exact connection.

  Use a `NodeWire.Conn` from a callback or `NodeWire.Server.connection/2`. `:ok`
  means the message was queued, not that the callback has run. If the connection has
  ended, returns `{:error, :stale_connection}`. If too much is queued, returns
  `{:error, :busy}`; notifications and sends share the same limits.

  Accepts `:timeout_ms` (default 5,000, or `:infinity`). After
  `{:error, {:outcome_unknown, :timeout}}` the message may still be handled, so only
  retry if a duplicate is harmless. Messages that look like NodeWire's own socket or
  timer messages are ignored. Never call this from the same connection's handler.
  """
  @spec notify(NodeWire.Conn.t(), term(), NodeWire.call_options()) ::
          :ok | {:error, :busy | :stale_connection | {:outcome_unknown, term()}}
  def notify(conn, message, opts \\ [])

  def notify(%NodeWire.Conn{} = conn, message, opts) do
    request(conn, :notify, {:notify, conn.id, message}, opts)
  end

  @doc false
  def send(%NodeWire.Conn{} = conn, message, opts),
    do: request(conn, lane(conn, message, opts), {:send, message, opts}, opts)

  # Retain the original owner-PID interface. Only a small lookup is queued
  # before admission; application payloads stay in the caller until accepted.
  def send(pid, message, opts) when is_pid(pid) do
    case GenServer.call(pid, :connection) do
      %NodeWire.Conn{} = conn -> send(conn, message, opts)
      _ -> {:error, :not_connected}
    end
  catch
    :exit, _ -> {:error, :not_connected}
  end

  # The session reports refused keys and invalid messages.
  defp lane(%{protocol: protocol}, {name, _}, opts) when protocol != nil do
    case NodeWire.Protocol.lane(protocol, name, opts) do
      {:ok, lane} -> lane
      _ -> :default
    end
  end

  defp lane(_, _, _), do: :default

  defp request(conn, lane, request, opts) do
    bytes = :erlang.external_size(request)

    case NodeWire.Admission.checkout(conn.admission, lane, bytes) do
      {:ok, token, measurements} ->
        NodeWire.Events.emit(:admission_accepted, conn, nil, measurements)
        started = System.monotonic_time()

        try do
          GenServer.call(
            conn.owner,
            {:admitted, token, started, request},
            Keyword.get(opts, :timeout_ms, 5000)
          )
        catch
          :exit, {:timeout, _} -> {:error, {:outcome_unknown, :timeout}}
          :exit, {:noproc, _} -> {:error, :stale_connection}
          :exit, _ -> {:error, {:outcome_unknown, :connection_lost}}
        end

      {:error, :busy, measurements} ->
        NodeWire.Events.emit(
          :admission_rejected,
          conn,
          :busy,
          Map.put(measurements, :bytes, bytes)
        )

        {:error, :busy}

      error ->
        error
    end
  end

  @doc false
  def close(conn, reason) do
    try do
      GenServer.call(conn.owner, {:close, conn.id, reason})
    catch
      :exit, {:timeout, _} -> {:error, {:outcome_unknown, :timeout}}
      :exit, _ -> {:error, :not_connected}
    end
  end
end
