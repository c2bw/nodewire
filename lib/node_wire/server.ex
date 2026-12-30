defmodule NodeWire.Server do
  @moduledoc "Accepts agent connections and sends messages to agents by identity."
  use Supervisor

  @doc "Builds a supervisor child spec, validating the endpoint options. See `NodeWire`."
  @spec child_spec(NodeWire.options()) :: Supervisor.child_spec()
  def child_spec(opts) do
    configs = NodeWire.Config.build_all(opts, :server)

    %{
      id: Keyword.get(opts, :name, __MODULE__),
      start: {__MODULE__, :start_link, [configs]},
      type: :supervisor
    }
  end

  @doc """
  Starts a linked server supervisor. Accepts the endpoint options in `NodeWire`.

  Returns once it listens on every transport; peer authentication and readiness happen
  later. Invalid configuration raises. Listener startup failures return errors.

  Stopping the server gives messages already sent about a second to arrive, and tells the
  clients, which then have the reason `:server_shutdown`. Transports stop one after the
  other.
  """
  @spec start_link(NodeWire.options()) :: Supervisor.on_start()
  def start_link([%NodeWire.Config{} = c | _] = configs),
    do: Supervisor.start_link(__MODULE__, configs, Keyword.take(c.opts, [:name]))

  def start_link(opts), do: start_link(NodeWire.Config.build_all(opts, :server))

  @doc false
  def init([c | _] = configs) do
    # Belongs to this supervisor, so it lasts as long as the server.
    table = :ets.new(__MODULE__, [:public])

    Supervisor.init(
      [
        {NodeWire.Server.Presence, {table, c.opts[:lifecycle_observer]}},
        {NodeWire.Server.Registry, table},
        {DynamicSupervisor, strategy: :one_for_one, max_children: c.limits[:max_connections]}
      ] ++ listeners(configs),
      # Each depends on those before it.
      strategy: :rest_for_one
    )
  end

  # If the only transport can't be restarted, the server fails.
  defp listeners([c]), do: listener_children(c, nil)

  # With several, only the one that failed does.
  defp listeners(configs) do
    for {c, index} <- Enum.with_index(configs) do
      # Set once it has listened. This outlives the listener, unlike its state.
      started = :atomics.new(1, [])

      %{
        id: {:transport, index, NodeWire.Transport.name(c.transport_module)},
        start:
          {Supervisor, :start_link, [listener_children(c, started), [strategy: :one_for_all]]},
        type: :supervisor
      }
    end
  end

  # The listener finds the task supervisor beside it.
  defp listener_children(c, started),
    do: [
      {Task.Supervisor, max_children: c.limits[:max_handshakes]},
      {NodeWire.Server.Listener, {self(), c, started}}
    ]

  # In the order in which they were configured. The name is nil if there is only one.
  defp transports(server) do
    children = Supervisor.which_children(server)

    case for({{:transport, index, name}, pid, _, _} <- children, do: {index, name, pid}) do
      [] ->
        [{nil, child(server, NodeWire.Server.Listener)}]

      transports ->
        for {_, name, pid} <- Enum.sort(transports),
            do: {name, is_pid(pid) && child(pid, NodeWire.Server.Listener)}
    end
  end

  @doc false
  def listener(server, transport) do
    transports = transports(server)

    case Enum.find(transports, hd(transports), fn {name, _} -> name == transport end) do
      {_, pid} when is_pid(pid) -> pid
      _ -> exit(:not_listening)
    end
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

  @doc """
  Tells the calling process about agents that come and go, and returns the connections that
  exist now.

      {:ok, conns} = NodeWire.Server.subscribe(MyApp.AgentServer)

  From then on it receives `{:nodewire, event, conn, reason}`, without a gap or an overlap
  with the returned list:

    * `:connected` — an agent has logged in.
    * `:ready` — it has reached the ready phase.
    * `:updated` — its handler changed `conn.metadata`.
    * `:disconnected` — its connection ended, for `reason`. Otherwise the reason is `nil`.

  This continues until the caller exits or calls `unsubscribe/1`, even if a part of the server
  fails and restarts: the connections that end are reported. Only when the server itself is
  stopped or replaced by its supervisor does it end, so monitor the server if that can happen
  while the caller keeps running. Subscribing again has no effect, except for the new list.
  """
  @spec subscribe(Supervisor.supervisor()) :: {:ok, [NodeWire.Conn.t()]}
  def subscribe(server), do: GenServer.call(child(server, NodeWire.Server.Presence), :subscribe)

  @doc "Ends a subscription of the calling process. Messages already sent may still be waiting."
  @spec unsubscribe(Supervisor.supervisor()) :: :ok
  def unsubscribe(server),
    do: GenServer.call(child(server, NodeWire.Server.Presence), :unsubscribe)

  @doc "Looks up an authenticated identity; returns `:error` if absent or unavailable."
  @spec connection(Supervisor.supervisor(), String.t()) :: {:ok, NodeWire.Conn.t()} | :error
  def connection(server, identity) do
    GenServer.call(child(server, NodeWire.Server.Registry), {:connection, identity})
  catch
    :exit, _ -> :error
  end

  @doc """
  Returns the bound port, TCP for TLS or UDP for QUIC; useful with port 0.

  Give the transport, `:tls` or `:quic`, if the server uses both. The default is the one
  listed first. Raises if the server doesn't use that transport, and exits if it isn't
  listening at the moment. The `:local` transport has no port, so this is `nil` for it.
  """
  @spec port(Supervisor.supervisor(), :tls | :quic | :local | nil) :: :inet.port_number() | nil
  def port(server, transport \\ nil) do
    case GenServer.call(listener(server, transport), {:port, transport}) do
      {:ok, port} -> port
      {:error, :not_listening} -> exit(:not_listening)
      {:error, :unknown} -> raise ArgumentError, "the server doesn't use #{inspect(transport)}"
    end
  end

  @doc """
  Makes new connections use the certificate and key files as they are now.

  Replace the files first. Existing connections aren't affected. Only the server's own
  certificate is read again, not `:cacertfile`.

  On QUIC, returns an error and keeps the current certificate if the files can't be used.
  On TLS, the files aren't checked, and Erlang's certificate cache is cleared for the whole
  node. Exits if the listener is unavailable.

  If the server uses both, it tries both, and returns the first error. That is
  `:not_listening` for a transport that failed and hasn't recovered yet.
  """
  @spec reload_certs(Supervisor.supervisor()) :: :ok | {:error, term()}
  def reload_certs(server) do
    results = for {_, pid} <- transports(server), do: reload_listener(pid)
    Enum.find(results, :ok, &(&1 != :ok))
  end

  defp reload_listener(pid) when is_pid(pid), do: GenServer.call(pid, :reload_certs)
  defp reload_listener(_), do: {:error, :not_listening}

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
  Asks an agent something and waits for the answer.

  The message must have a [`:reply`](sending-messages.html#asking-for-a-reply) in its
  protocol. Returns `{:ok, payload}` with that message's payload. The agent's handler answers
  in `c:NodeWire.Handler.handle_call/4`.

      {:ok, result} = NodeWire.Server.call(MyApp.AgentServer, "agent-01", {:job, job})

  Options: `:timeout_ms` (default 5,000, or `:infinity`) for the whole exchange, and `:key`
  as in `send/4`. Errors are those of `send/4`, and `{:error, :not_supported}` if the agent
  can't answer: its handler has no `handle_call/4`, or it runs NodeWire before 0.2.3. After
  `{:error, {:outcome_unknown, reason}}`, the agent may or may not have done what was asked.
  """
  @spec call(Supervisor.supervisor(), String.t(), NodeWire.message(), NodeWire.request_options()) ::
          NodeWire.call_result()
  def call(server, identity, message, opts \\ []) do
    case connection(server, identity) do
      {:ok, conn} -> NodeWire.Connection.call(conn, message, opts)
      :error -> {:error, :not_connected}
    end
  end

  @doc """
  Sends a message to many agents at once, and returns each one's result by identity.

  By default these are all connected agents. `:to` limits them to a list of identities, or
  to those for whose `NodeWire.Conn` a function returns true. Other options are those of
  `send/4`. A slow agent doesn't hold up the others, but this returns only when all have a
  result.

      NodeWire.Server.broadcast(MyApp.AgentServer, {:reload, %{}},
        to: &("reload.v1" in &1.capabilities)
      )
      # => %{"agent-01" => :ok, "agent-02" => {:error, :busy}}
  """
  @spec broadcast(Supervisor.supervisor(), NodeWire.message(), [
          {:to, [String.t()] | (NodeWire.Conn.t() -> as_boolean(term()))}
          | {:timeout_ms, timeout()}
          | {:on_sent, term()}
          | {:key, term()}
        ]) :: %{String.t() => NodeWire.send_result()}
  def broadcast(server, message, opts \\ []) do
    {to, opts} = Keyword.pop(opts, :to, fn _ -> true end)
    connected = Map.new(connections(server), &{&1.identity, &1})

    targets =
      if is_list(to),
        do: Enum.map(Enum.uniq(to), &{&1, connected[&1]}),
        else: Enum.filter(connected, fn {_, conn} -> to.(conn) end)

    {found, missing} = Enum.split_with(targets, &elem(&1, 1))

    found
    |> Task.async_stream(
      fn {identity, conn} -> {identity, NodeWire.Connection.send(conn, message, opts)} end,
      max_concurrency: max(length(found), 1),
      timeout: :infinity,
      ordered: false
    )
    |> Enum.map(fn {:ok, result} -> result end)
    |> Kernel.++(for {identity, _} <- missing, do: {identity, {:error, :not_connected}})
    |> Map.new()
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
