defmodule NodeWire.Server.Listener do
  @moduledoc false
  use GenServer
  require Logger

  @accept_retry_ms 100

  # Long enough that repeated failures don't exceed what a supervisor allows, which would
  # end the connections on the server's other transports.
  @listen_retry_ms 2_000

  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)

  # `started` is nil if this is the server's only transport.
  def init({server, c, started}) do
    # So that terminate/2 runs when the server stops.
    Process.flag(:trap_exit, true)
    [parent | _] = Process.get(:"$ancestors")

    s = %{
      server: server,
      # Has the handshakes' supervisor
      parent: parent,
      c: c,
      # nil while it can't listen
      listener: nil,
      port: nil,
      acceptor: nil,
      # The sessions' supervisor, once it has been looked up
      sessions: nil
    }

    # The server is still starting, or already stopping, when the listener could ask.
    listener = self()

    spawn_link(fn ->
      send(listener, {:sessions, NodeWire.Server.child(server, DynamicSupervisor)})
    end)

    if started && :atomics.get(started, 1) == 1 do
      Process.send_after(self(), {:listen, nil}, @listen_retry_ms)
      {:ok, s}
    else
      case listen(s) do
        {:ok, s} ->
          if started, do: :atomics.put(started, 1, 1)
          {:ok, s, {:continue, :accept}}

        {:error, reason} ->
          {:stop, reason}
      end
    end
  end

  defp listen(%{c: %{transport_module: transport} = c} = s) do
    with {:ok, listener} <- transport.listen(c),
         do: {:ok, %{s | listener: listener, port: transport.port(listener)}}
  end

  def format_status(_), do: %{state: :redacted}

  def handle_continue(:accept, s) do
    # The acceptor is linked to this listener; passive sockets are handed to bounded workers.
    {:noreply, %{s | acceptor: spawn_link(fn -> accept(s, nil) end)}}
  end

  def handle_call({:port, transport}, _, s) do
    cond do
      transport not in [nil, name(s)] -> {:reply, {:error, :unknown}, s}
      s.listener == nil -> {:reply, {:error, :not_listening}, s}
      true -> {:reply, {:ok, s.port}, s}
    end
  end

  # Files are read when it listens again, but TLS may have cached them.
  def handle_call(:reload_certs, _, %{listener: nil} = s),
    do: {:reply, {:error, :not_listening}, s}

  def handle_call(:reload_certs, _, s),
    do: {:reply, s.c.transport_module.reload_certs(s.listener, s.c), s}

  def handle_info({:sessions, pid}, s), do: {:noreply, %{s | sessions: pid}}

  # `last_error` limits logging to once per run of identical failures.
  def handle_info({:listen, last_error}, s) do
    case listen(s) do
      {:ok, s} ->
        {:noreply, s, {:continue, :accept}}

      {:error, reason} ->
        if reason != last_error,
          do: Logger.warning("nodewire cannot listen on #{name(s)}, retrying: #{inspect(reason)}")

        Process.send_after(self(), {:listen, reason}, @listen_retry_ms)
        {:noreply, s}
    end
  end

  # Without trap_exit, this would have ended the listener. The supervisor reports it.
  def handle_info({:EXIT, _, reason}, s) when reason != :normal,
    do: {:stop, {:shutdown, reason}, s}

  def handle_info(_, s), do: {:noreply, s}

  # The listener is the first child to stop. On QUIC, the sessions need its socket to deliver
  # what was sent.
  def terminate(_, s) do
    if s.acceptor do
      Process.unlink(s.acceptor)
      Process.exit(s.acceptor, :kill)
    end

    NodeWire.Session.finish_all(sessions(s.sessions, s.c.transport_module), :killed)
    if s.listener, do: s.c.transport_module.close_listener(s.listener)
  end

  defp name(s), do: NodeWire.Transport.name(s.c.transport_module)

  defp sessions(nil, _), do: []

  # Those on this transport, see start_session/2
  defp sessions(supervisor, transport) do
    for {_, pid, _, modules} <- DynamicSupervisor.which_children(supervisor),
        is_pid(pid) and transport in modules,
        do: pid
  catch
    :exit, _ -> []
  end

  # `last_error` limits logging to once per run of identical failures.
  defp accept(s, last_error) do
    transport = s.c.transport_module

    case transport.accept(s.listener) do
      {:ok, pending} ->
        tasks = NodeWire.Server.child(s.parent, Task.Supervisor)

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

    # The supervisor has the sessions of all transports. This tells them apart.
    spec =
      Supervisor.child_spec({NodeWire.Session, {s.c, registry, nil}},
        modules: [NodeWire.Session, transport]
      )

    case DynamicSupervisor.start_child(supervisor, spec) do
      {:ok, pid} ->
        case transport.controlling_process(link, pid) do
          :ok ->
            try do
              GenServer.call(pid, {:bootstrap, link}, s.c.handshake_timeout)
            catch
              :exit, reason ->
                # The session is stuck, so it can't report this itself.
                if match?({:timeout, _}, reason), do: refused(s, :handshake_timeout)
                Process.exit(pid, :kill)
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
