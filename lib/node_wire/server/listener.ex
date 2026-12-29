defmodule NodeWire.Server.Listener do
  @moduledoc false
  use GenServer
  require Logger

  @accept_retry_ms 100
  @busy_timeout_ms 1_000

  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)

  def init({server, c}) do
    # So that terminate/2 runs when the server stops.
    if c.transport_module.needs_finish?(), do: Process.flag(:trap_exit, true)

    case c.transport_module.listen(c) do
      {:ok, listener} ->
        s = %{
          server: server,
          c: c,
          listener: listener,
          port: c.transport_module.port(listener),
          acceptor: nil,
          # The sessions' supervisor, once the acceptor has looked it up
          sessions: nil
        }

        {:ok, s, {:continue, :accept}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  def format_status(_), do: %{state: :redacted}

  def handle_continue(:accept, s) do
    # The acceptor is linked to this listener; passive sockets are handed to bounded workers.
    listener = self()

    acceptor =
      spawn_link(fn ->
        # The server is still starting, or already stopping, when the listener could ask.
        send(listener, {:sessions, NodeWire.Server.child(s.server, DynamicSupervisor)})
        accept(s, nil)
      end)

    {:noreply, %{s | acceptor: acceptor}}
  end

  def handle_call(:port, _, s), do: {:reply, s.port, s}

  def handle_call(:reload_certs, _, s),
    do: {:reply, s.c.transport_module.reload_certs(s.listener, s.c), s}

  def handle_info({:sessions, pid}, s), do: {:noreply, %{s | sessions: pid}}

  # Without trap_exit, this would have ended the listener. The supervisor reports it.
  def handle_info({:EXIT, _, reason}, s) when reason != :normal,
    do: {:stop, {:shutdown, reason}, s}

  def handle_info(_, s), do: {:noreply, s}

  # Only runs when trapping exits. The sessions need the listener's socket to deliver what
  # was sent, and the listener is the first child to stop.
  def terminate(_, s) do
    if s.acceptor do
      Process.unlink(s.acceptor)
      Process.exit(s.acceptor, :kill)
    end

    NodeWire.Session.finish_all(sessions(s.sessions), :killed)
    s.c.transport_module.close_listener(s.listener)
  end

  defp sessions(nil), do: []

  defp sessions(supervisor) do
    for {_, pid, _, _} <- DynamicSupervisor.which_children(supervisor), is_pid(pid), do: pid
  catch
    :exit, _ -> []
  end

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
        # Closing a TCP socket with the HELLO unread resets it, and the client then loses the
        # answer.
        {_, _, link} = transport.recv_control(link, @busy_timeout_ms)
        reject = NodeWire.Control.encode(:reject, %{"code" => "server_busy"})
        transport.close(link, reject, 1_000)

      _ ->
        transport.close(link, nil, 0)
    end
  catch
    _, _ -> s.c.transport_module.close(link, nil, 0)
  end
end
