defmodule NodeWire.Connection do
  @moduledoc """
  Works with one specific connection from other processes.

  Get a `NodeWire.Conn` from a callback or `NodeWire.Server.connection/2`. Once that
  connection has ended, these return `{:error, :stale_connection}`, even if the agent has
  connected again. To reach an agent whichever connection it has, use `NodeWire.Server`.

  Never call these from the same connection's handler: the process would wait for itself.
  """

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

  @doc "Sends a message as `NodeWire.Server.send/4` does, but only on this connection."
  @spec send(NodeWire.Conn.t(), NodeWire.message(), NodeWire.send_options()) ::
          NodeWire.send_result()
  def send(conn, message, opts \\ [])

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

  @doc "Asks for a reply as `NodeWire.Server.call/4` does, but only on this connection."
  @spec call(NodeWire.Conn.t(), NodeWire.message(), NodeWire.request_options()) ::
          NodeWire.call_result()
  def call(%NodeWire.Conn{} = conn, message, opts \\ []) do
    opts = Keyword.put_new(opts, :timeout_ms, 5000)
    request(conn, lane(conn, message, opts), {:call, message, opts}, opts)
  end

  @doc """
  Answers a call that `c:NodeWire.Handler.handle_call/4` left open.

  `from` is that callback's argument, and `payload` is that of the message declared as
  `:reply`. The result and options are those of `NodeWire.Server.send/4`, without
  `:on_sent`. `:ok` doesn't mean that the caller was still waiting.
  """
  @spec reply(NodeWire.from(), term(), NodeWire.request_options()) :: NodeWire.send_result()
  def reply({%NodeWire.Conn{} = conn, number, name}, payload, opts \\ []) do
    message = {name, payload}
    request(conn, lane(conn, message, opts), {:reply, number, message, opts}, opts)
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

  @doc """
  Closes this connection. The reason and result are those of `NodeWire.Server.disconnect/3`,
  except that a connection that has already ended gives `{:error, :not_connected}` or
  `{:error, :stale_connection}`.
  """
  @spec close(NodeWire.Conn.t(), atom()) ::
          :ok
          | {:error, :not_connected | :stale_connection | {:outcome_unknown, :timeout}}
  def close(%NodeWire.Conn{} = conn, reason \\ :normal) do
    try do
      GenServer.call(conn.owner, {:close, conn.id, reason})
    catch
      :exit, {:timeout, _} -> {:error, {:outcome_unknown, :timeout}}
      :exit, _ -> {:error, :not_connected}
    end
  end
end
