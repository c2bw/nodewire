defmodule NodeWire.Server.Listener do
  @moduledoc false
  use GenServer
  require Logger

  # Resource exhaustion and per-connection network errors reported by accept.
  # The listening socket is still usable, so existing connections must survive.
  @transient_accept_errors [
    :emfile,
    :enfile,
    :enobufs,
    :enomem,
    :system_limit,
    :econnaborted,
    :eproto,
    :enetdown,
    :enetunreach,
    :ehostdown,
    :ehostunreach
  ]
  @accept_retry_ms 100

  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)

  def init({server, c}) do
    result =
      try do
        :ssl.listen(
          Keyword.fetch!(c.transport, :port),
          NodeWire.Config.socket_options(c, :handshake)
          |> Keyword.put(:reuseaddr, true)
          # Erlang's default of 5 drops connections when many clients arrive together.
          |> Keyword.put_new(:backlog, 1024)
          |> Kernel.++(NodeWire.Config.extra_socket_options(c))
        )
      rescue
        _ -> {:error, :tls_configuration_failed}
      end

    case result do
      {:ok, socket} ->
        {:ok, {_, port}} = :ssl.sockname(socket)
        {:ok, %{server: server, c: c, socket: socket, port: port}, {:continue, :accept}}

      # Socket errors, such as a port already in use or not permitted.
      {:error, reason} when is_atom(reason) ->
        {:stop, reason}

      _ ->
        {:stop, :tls_configuration_failed}
    end
  end

  def format_status(_), do: %{state: :redacted}

  def handle_continue(:accept, s) do
    # The acceptor is linked to this listener; passive sockets are handed to bounded workers.
    spawn_link(fn -> accept(s, nil) end)
    {:noreply, s}
  end

  def handle_call(:port, _, s), do: {:reply, s.port, s}
  def terminate(_, s), do: :ssl.close(s.socket)

  # `last_error` limits logging to once per run of identical failures.
  defp accept(s, last_error) do
    case :ssl.transport_accept(s.socket) do
      {:ok, socket} ->
        tasks = NodeWire.Server.child(s.server, Task.Supervisor)

        case Task.Supervisor.start_child(tasks, fn ->
               receive do
                 {:socket, sock} -> bootstrap(sock, s)
               end
             end) do
          {:ok, pid} ->
            case :ssl.controlling_process(socket, pid) do
              :ok ->
                send(pid, {:socket, socket})

              _ ->
                :ssl.close(socket, 0)
                Process.exit(pid, :kill)
            end

          _ ->
            refused(s, :max_handshakes)
            discard(socket)
        end

        accept(s, nil)

      {:error, :closed} ->
        :ok

      {:error, reason} when reason in @transient_accept_errors ->
        if reason != last_error,
          do: Logger.warning("nodewire cannot accept connections, retrying: #{reason}")

        Process.sleep(@accept_retry_ms)
        accept(s, reason)

      _ ->
        exit(:accept_failed)
    end
  end

  # Connections that end before a session exists would otherwise leave no trace.
  defp refused(s, reason) do
    conn = %NodeWire.Conn{role: :server, endpoint: NodeWire.Config.endpoint(s.c)}
    NodeWire.Events.emit(:connection_refused, conn, reason)
  end

  # Closing an unstarted TLS state machine may postpone the close call. Changing
  # its controlling process to a short-lived owner makes ownership death terminal.
  # The acceptor waits for this one closer; rejection never creates an unbounded pool.
  defp discard(socket) do
    {pid, ref} =
      spawn_monitor(fn ->
        receive do
          :close -> :ok
        end
      end)

    :ssl.controlling_process(socket, pid)
    send(pid, :close)

    receive do
      {:DOWN, ^ref, :process, ^pid, _} -> :ok
    end
  end

  defp bootstrap(socket, s) do
    try do
      case :ssl.handshake(socket, s.c.tls_timeout) do
        {:ok, socket} ->
          registry = NodeWire.Server.child(s.server, NodeWire.Server.Registry)
          supervisor = NodeWire.Server.child(s.server, DynamicSupervisor)

          case DynamicSupervisor.start_child(supervisor, {NodeWire.Session, {s.c, registry, nil}}) do
            {:ok, pid} ->
              case :ssl.controlling_process(socket, pid) do
                :ok ->
                  try do
                    GenServer.call(pid, {:bootstrap, socket}, s.c.handshake_timeout)
                  catch
                    :exit, _ -> Process.exit(pid, :kill)
                  end

                _ ->
                  Process.exit(pid, :kill)
                  :ssl.close(socket, 0)
              end

            {:error, :max_children} ->
              refused(s, :max_connections)
              :ssl.send(socket, NodeWire.Control.encode(:reject, %{"code" => "server_busy"}))
              :ssl.close(socket, 0)

            _ ->
              :ssl.close(socket, 0)
          end

        _ ->
          refused(s, :tls_handshake_failed)
          :ssl.close(socket, 0)
      end
    catch
      _, _ -> :ssl.close(socket, 0)
    end
  end
end
