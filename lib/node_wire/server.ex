defmodule NodeWire.Server do
  @moduledoc "Accepts agent connections and sends messages to agents by identity."
  use Supervisor

  @doc "Builds a supervisor child spec, validating the endpoint options. See `NodeWire`."
  @spec child_spec(NodeWire.options()) :: Supervisor.child_spec()
  def child_spec(opts) do
    c = NodeWire.Config.build(opts, :server)

    %{
      id: Keyword.get(opts, :name, __MODULE__),
      start: {__MODULE__, :start_link, [c]},
      type: :supervisor
    }
  end

  @doc """
  Starts a linked server supervisor. Accepts the endpoint options in `NodeWire`.

  Returns once the listener starts; peer authentication and readiness happen
  later. Invalid configuration raises. Listener startup failures return errors.

  Stopping the server gives messages already sent about a second to arrive, and tells the
  clients, which then have the reason `:server_shutdown`.
  """
  @spec start_link(NodeWire.options()) :: Supervisor.on_start()
  def start_link(%NodeWire.Config{} = c),
    do: Supervisor.start_link(__MODULE__, c, Keyword.take(c.opts, [:name]))

  def start_link(opts), do: start_link(NodeWire.Config.build(opts, :server))

  @doc false
  def init(c) do
    Supervisor.init(
      [
        {NodeWire.Server.Registry, observer: c.opts[:lifecycle_observer]},
        {DynamicSupervisor, strategy: :one_for_one, max_children: c.limits[:max_connections]},
        {Task.Supervisor, max_children: c.limits[:max_handshakes]},
        {NodeWire.Server.Listener, {self(), c}}
      ],
      strategy: :one_for_all
    )
  end

  @doc false
  def child(server, module) do
    Supervisor.which_children(server)
    |> Enum.find_value(fn {id, p, _, _} -> if id == module, do: p end)
  end

  @doc """
  Lists connection snapshots, including connections still initializing.

  Filter by the configured ready phase before dispatching work. Snapshots can
  become stale immediately. Exits if the server or registry is unavailable.
  """
  @spec connections(Supervisor.supervisor()) :: [NodeWire.Conn.t()]
  def connections(server),
    do: GenServer.call(child(server, NodeWire.Server.Registry), :connections)

  @doc "Looks up an authenticated identity; returns `:error` if absent or unavailable."
  @spec connection(Supervisor.supervisor(), String.t()) :: {:ok, NodeWire.Conn.t()} | :error
  def connection(server, identity) do
    GenServer.call(child(server, NodeWire.Server.Registry), {:connection, identity})
  catch
    :exit, _ -> :error
  end

  @doc """
  Returns the bound port, TCP for TLS or UDP for QUIC; useful with port 0.

  Exits if the listener is unavailable.
  """
  @spec port(Supervisor.supervisor()) :: :inet.port_number()
  def port(server), do: GenServer.call(child(server, NodeWire.Server.Listener), :port)

  @doc """
  Makes new connections use the certificate and key files as they are now.

  Replace the files first. Existing connections aren't affected. Only the server's own
  certificate is read again, not `:cacertfile`.

  On QUIC, returns an error and keeps the current certificate if the files can't be used.
  On TLS, the files aren't checked, and Erlang's certificate cache is cleared for the whole
  node. Exits if the listener is unavailable.
  """
  @spec reload_certs(Supervisor.supervisor()) :: :ok | {:error, term()}
  def reload_certs(server),
    do: GenServer.call(child(server, NodeWire.Server.Listener), :reload_certs)

  @doc """
  Sends a declared message to an authenticated identity.

  Options: `:timeout_ms` (default 5,000) and `:on_sent` (an arbitrary tracking
  tag). A tag invokes `c:NodeWire.Handler.handle_sent/3` after the local write.
  `:key` (any term) [orders](ordering.html) the message with others that have the same
  key, and is refused unless its protocol names a group for it.
  Returns `{:error, :not_connected}` when the identity cannot be resolved.
  Phase and validation checks run before writing. See `NodeWire` for delivery,
  admission and unknown-outcome semantics. Do not call synchronously from the
  target connection's handler; return a send action instead.
  """
  @spec send(Supervisor.supervisor(), String.t(), NodeWire.message(), NodeWire.send_options()) ::
          NodeWire.send_result()
  def send(server, identity, message, opts \\ []) do
    case connection(server, identity) do
      {:ok, conn} -> NodeWire.Connection.send(conn, message, opts)
      :error -> {:error, :not_connected}
    end
  end

  @doc """
  Closes an agent's current connection (default reason `:normal`).

  The client sees the reason if it is `:normal`, `:server_shutdown`,
  `:client_shutdown`, `:readiness_timeout`, `:heartbeat_timeout` or
  `:protocol_error`; anything else becomes `:protocol_error`. Waits up to 5,000 ms,
  after which the outcome is unknown. Returns `{:error, :not_connected}` if there is
  no such connection.

  The client reconnects unless its `:reconnect_policy` marks the reason permanent.
  """
  @spec disconnect(Supervisor.supervisor(), String.t(), atom()) ::
          :ok | {:error, :not_connected | {:outcome_unknown, :timeout}}
  def disconnect(server, identity, reason \\ :normal) do
    case connection(server, identity) do
      {:ok, conn} -> NodeWire.Connection.close(conn, reason)
      :error -> {:error, :not_connected}
    end
  end
end
