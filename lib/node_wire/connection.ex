defmodule NodeWire.Connection do
  @moduledoc "Instance-scoped notifications and bounded transport calls."

  @doc """
  Queues a message for `c:NodeWire.Handler.handle_info/3` on this exact connection.

  Use a snapshot from a callback or registry lookup for asynchronous work.
  `:ok` acknowledges queuing, not callback completion. Old instances return
  `{:error, :stale_connection}`; overload returns `{:error, :busy}` before dispatch.
  Notifications and public sends share the same admission budget.

  Accepts `:timeout_ms` (default 5,000, or `:infinity`) for the dispatch wait.
  `{:error, {:outcome_unknown, :timeout}}` does not cancel queued work; do not
  automatically replay it. Reserved transport/timer tuples are ignored.
  Never call synchronously from the same connection's handler.
  """
  @spec notify(NodeWire.Conn.t(), term(), NodeWire.call_options()) ::
          :ok | {:error, :busy | :stale_connection | {:outcome_unknown, term()}}
  def notify(conn, message, opts \\ [])

  def notify(%NodeWire.Conn{} = conn, message, opts) do
    request(conn, {:notify, conn.id, message}, opts)
  end

  @doc false
  def send(%NodeWire.Conn{} = conn, message, opts),
    do: request(conn, {:send, message, opts}, opts)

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

  defp request(conn, request, opts) do
    bytes = :erlang.external_size(request)

    case NodeWire.Admission.checkout(conn.admission, bytes) do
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
