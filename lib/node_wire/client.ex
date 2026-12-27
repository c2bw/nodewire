defmodule NodeWire.Client do
  @moduledoc "Keeps one connection to a server, reconnecting with fresh handler state when it is lost."
  use GenServer

  @doc "Builds a child spec, validating the endpoint options. See `NodeWire`."
  @spec child_spec(NodeWire.options()) :: Supervisor.child_spec()
  def child_spec(opts) do
    c = NodeWire.Config.build(opts, :client)
    %{id: Keyword.get(opts, :name, __MODULE__), start: {__MODULE__, :start_link, [c]}}
  end

  @doc """
  Starts a linked persistent client using the endpoint options in `NodeWire`.

  Connecting, authentication and readiness are asynchronous. Invalid
  configuration raises; observe `status/1` for subsequent connection failures.
  Handler state is initialized afresh on every connection attempt.
  """
  @spec start_link(NodeWire.options()) :: GenServer.on_start()
  def start_link(%NodeWire.Config{} = c),
    do: GenServer.start_link(__MODULE__, c, Keyword.take(c.opts, [:name]))

  def start_link(opts), do: start_link(NodeWire.Config.build(opts, :client))

  @doc """
  Sends through the current connection; returns `:not_connected` if unavailable.

  Accepts `:timeout_ms` (default 5,000) and `:on_sent` tracking tags, as in
  `NodeWire.Server.send/4`. Messages are never automatically replayed after
  reconnect. See `NodeWire` for local-write success and unknown outcomes.
  Return send actions from handlers instead of synchronously sending to yourself.
  """
  @spec send(GenServer.server(), NodeWire.message(), NodeWire.send_options()) ::
          NodeWire.send_result()
  def send(client, message, opts \\ []) do
    case GenServer.call(client, :owner) do
      nil -> {:error, :not_connected}
      conn -> NodeWire.Connection.send(conn, message, opts)
    end
  catch
    :exit, _ -> {:error, :not_connected}
  end

  @typedoc "Latest asynchronous connection state, snapshot and failure reason."
  @type status :: %{
          state: :negotiated | :disconnected,
          connection: NodeWire.Conn.t() | nil,
          reason: atom() | NodeWire.Error.t() | nil
        }
  @doc """
  Returns the latest connection snapshot and failure reason.

  `:negotiated` does not imply application readiness; inspect the snapshot's
  phase. `:disconnected` also covers attempts in progress. Successful attempts
  clear earlier reasons. Exits if the client process is unavailable.
  """
  @spec status(GenServer.server()) :: status()
  def status(client), do: GenServer.call(client, :status)

  @doc """
  Kills the current session and disables retries until `reconnect/1` is called.

  This does not perform a graceful CLOSE exchange. Exits if the client is unavailable.
  """
  @spec disconnect(GenServer.server()) :: :ok
  def disconnect(client), do: GenServer.call(client, :disconnect)

  @doc """
  Kills any existing session and starts a fresh asynchronous connection attempt.

  Re-enables attempts after `disconnect/1` or a permanent failure. The configured
  automatic reconnect policy still applies to later failures. Exits if unavailable.
  """
  @spec reconnect(GenServer.server()) :: :ok
  def reconnect(client), do: GenServer.call(client, :reconnect)

  @doc false
  def init(c),
    do:
      {:ok,
       %{
         c: c,
         pid: nil,
         conn: nil,
         timer: nil,
         deadline: nil,
         generation: make_ref(),
         enabled: true,
         reason: nil
       }, {:continue, :connect}}

  @doc false
  def handle_continue(:connect, s), do: {:noreply, connect(s)}

  defp connect(s) do
    {:ok, pid} = NodeWire.Session.start({s.c, nil, self()})
    Process.monitor(pid)
    arm(%{s | pid: pid, conn: nil, reason: nil}, s.c.tls_timeout)
  end

  defp arm(s, ms) do
    ref = make_ref()
    %{s | deadline: ref, timer: Process.send_after(self(), {:deadline, ref}, ms)}
  end

  @doc false
  def handle_call(:owner, _, s), do: {:reply, s.conn, s}

  def handle_call(:status, _, s),
    do:
      {:reply,
       %{
         state: if(s.conn, do: :negotiated, else: :disconnected),
         connection: s.conn,
         reason: s.reason
       }, s}

  def handle_call(:disconnect, _, s) do
    if s.pid, do: Process.exit(s.pid, :kill)
    {:reply, :ok, %{s | enabled: false, generation: make_ref(), conn: nil}}
  end

  def handle_call(:reconnect, _, s) do
    if s.pid, do: Process.exit(s.pid, :kill)
    {:reply, :ok, connect(%{s | enabled: true, generation: make_ref()})}
  end

  @doc false
  def handle_info({:tls_connected, pid}, %{pid: pid} = s) do
    Process.cancel_timer(s.timer)
    {:noreply, arm(s, s.c.handshake_timeout)}
  end

  def handle_info({:session, pid, conn}, %{pid: pid} = s) do
    Process.cancel_timer(s.timer)
    {:noreply, %{s | conn: conn, reason: nil}}
  end

  def handle_info({:deadline, ref}, %{deadline: ref, pid: pid, conn: nil} = s)
      when is_pid(pid) do
    Process.exit(pid, :kill)
    {:noreply, %{s | reason: :handshake_timeout}}
  end

  def handle_info({:failed, pid, reason}, %{pid: pid} = s), do: {:noreply, %{s | reason: reason}}

  def handle_info({:DOWN, _, :process, pid, _}, %{pid: pid} = s) do
    Process.cancel_timer(s.timer)
    conn = s.conn || %NodeWire.Conn{role: :client, endpoint: Keyword.get(s.c.opts, :name)}
    s = %{s | pid: nil, conn: nil, reason: s.reason || :transport_closed}
    reconnect = Keyword.get(s.c.opts, :reconnect, [])

    if s.enabled and Keyword.get(reconnect, :enabled, true) and retry?(s.reason, s.c) do
      NodeWire.Events.emit(:reconnect_scheduled, conn, s.reason)

      Process.send_after(
        self(),
        {:retry, s.generation},
        Keyword.get(reconnect, :interval_ms, 20_000)
      )
    end

    {:noreply, s}
  end

  def handle_info({:retry, gen}, %{generation: gen, pid: nil, enabled: true} = s),
    do: {:noreply, connect(s)}

  def handle_info(_, s), do: {:noreply, s}

  defp retry?(r, c) do
    permanent = [
      :tls_verification_failed,
      :authentication_failed,
      :incompatible_protocol,
      :missing_capabilities,
      :invalid_handshake
    ]

    policy = Keyword.get(c.opts, :reconnect_policy, %{})

    default =
      if r in [
           nil,
           :transport_closed,
           :remote_closed,
           :normal,
           :server_shutdown,
           :heartbeat_timeout,
           :readiness_timeout,
           :handshake_timeout,
           :connect_failed,
           :server_busy,
           # The server may still hold this client's previous, half-open connection.
           :duplicate_identity
         ], do: :transient, else: :permanent

    r not in permanent and Map.get(policy, r, default) == :transient
  end

  @doc false
  def terminate(_, s), do: if(s.pid, do: Process.exit(s.pid, :kill))
  @doc false
  def format_status(_), do: %{state: :redacted}
end
