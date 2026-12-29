defmodule NodeWire.Server.Listener do
  @moduledoc false
  use GenServer
  require Logger

  @accept_retry_ms 100

  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)

  def init({server, c}) do
    case c.transport_module.listen(c) do
      {:ok, listener} ->
        s = %{server: server, c: c, listener: listener, port: c.transport_module.port(listener)}
        {:ok, s, {:continue, :accept}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  def format_status(_), do: %{state: :redacted}

  def handle_continue(:accept, s) do
    # The acceptor is linked to this listener; passive sockets are handed to bounded workers.
    spawn_link(fn -> accept(s, nil) end)
    {:noreply, s}
  end

  def handle_call(:port, _, s), do: {:reply, s.port, s}
  def terminate(_, s), do: s.c.transport_module.close_listener(s.listener)

  # `last_error` limits logging to once per run of identical failures.
  defp accept(s, last_error) do
    transport = s.c.transport_module

    case transport.accept(s.listener) do
      {:ok, pending} ->
        tasks = NodeWire.Server.child(s.server, Task.Supervisor)

        case Task.Supervisor.start_child(tasks, fn ->
               receive do
                 {:pending, pending} -> bootstrap(pending, s)
               end
             end) do
          {:ok, pid} ->
            case transport.controlling_process(pending, pid) do
              :ok ->
                send(pid, {:pending, pending})

              _ ->
                transport.discard(pending)
                Process.exit(pid, :kill)
            end

          _ ->
            refused(s, :max_handshakes)
            transport.discard(pending)
        end

        accept(s, nil)

      {:retry, reason} ->
        if reason != last_error,
          do: Logger.warning("nodewire cannot accept connections, retrying: #{reason}")

        Process.sleep(@accept_retry_ms)
        accept(s, reason)

      {:refused, reason} ->
        refused(s, reason)
        accept(s, nil)

      # Also when the listener is closed. The supervisor then replaces it. In a normal stop,
      # this process has gone before the listener closes, or nobody notices its exit.
      _ ->
        exit(:accept_failed)
    end
  end

  # Connections that end before a session exists would otherwise leave no trace.
  defp refused(s, reason),
    do: NodeWire.Events.emit(:connection_refused, NodeWire.Config.conn(s.c), reason)

  defp bootstrap(pending, s) do
    case handshake(pending, s) do
      {:ok, link} -> start_session(link, s)
      :failed -> s.c.transport_module.close(pending, nil, 0)
      :crashed -> s.c.transport_module.discard(pending)
    end
  end

  # Reports a failure before the close, which may wait for the peer.
  defp handshake(pending, s) do
    with {:error, reason} <- s.c.transport_module.handshake(pending, s.c) do
      refused(s, reason)
      :failed
    end
  catch
    _, _ -> :crashed
  end

  defp start_session(link, s) do
    transport = s.c.transport_module
    registry = NodeWire.Server.child(s.server, NodeWire.Server.Registry)
    supervisor = NodeWire.Server.child(s.server, DynamicSupervisor)

    case DynamicSupervisor.start_child(supervisor, {NodeWire.Session, {s.c, registry, nil}}) do
      {:ok, pid} ->
        case transport.controlling_process(link, pid) do
          :ok ->
            try do
              GenServer.call(pid, {:bootstrap, link}, s.c.handshake_timeout)
            catch
              :exit, _ -> Process.exit(pid, :kill)
            end

          _ ->
            Process.exit(pid, :kill)
            transport.close(link, nil, 0)
        end

      {:error, :max_children} ->
        refused(s, :max_connections)
        reject = NodeWire.Control.encode(:reject, %{"code" => "server_busy"})
        transport.close(link, reject, 1_000)

      _ ->
        transport.close(link, nil, 0)
    end
  catch
    _, _ -> s.c.transport_module.close(link, nil, 0)
  end
end
