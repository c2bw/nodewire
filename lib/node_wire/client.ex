defmodule NodeWire.Client do
  @moduledoc "Keeps one connection to a server, reconnecting with fresh handler state when it is lost."
  use GenServer

  @doc "Builds a child spec, validating the endpoint options. See `NodeWire`."
  @spec child_spec(NodeWire.options()) :: Supervisor.child_spec()
  def child_spec(opts) do
    configs = NodeWire.Config.build_all(opts, :client)
    %{id: Keyword.get(opts, :name, __MODULE__), start: {__MODULE__, :start_link, [configs]}}
  end

  @doc """
  Starts a linked persistent client using the endpoint options in `NodeWire`.

  Connecting, authentication and readiness are asynchronous. Invalid
  configuration raises; observe `status/1` for subsequent connection failures.
  Handler state is initialized afresh on every connection attempt.

  With several transports, each attempt [tries them in order](transports.html#falling-back)
  until the server can be reached.

  Stopping the client gives messages already sent about a second to arrive, and the server
  gets the reason `:client_shutdown`.
  They may be lost if it is killed instead.
  """
  @spec start_link(NodeWire.options()) :: GenServer.on_start()
  def start_link([%NodeWire.Config{} = c | _] = configs),
    do: GenServer.start_link(__MODULE__, configs, Keyword.take(c.opts, [:name]))

  def start_link(opts), do: start_link(NodeWire.Config.build_all(opts, :client))

  @doc """
  Sends through the current connection; returns `:not_connected` if unavailable.

  Accepts `:timeout_ms` (default 5,000), `:on_sent` tracking tags and an ordering
  `:key`, as in `NodeWire.Server.send/4`. Messages are never automatically replayed
  after reconnect. See `NodeWire` for local-write success and unknown outcomes.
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

  @doc """
  Asks the server something and waits for the answer, as `NodeWire.Server.call/4` does.

  Returns `{:error, :not_connected}` if there is no connection.
  """
  @spec call(GenServer.server(), NodeWire.message(), NodeWire.request_options()) ::
          NodeWire.call_result()
  def call(client, message, opts \\ []) do
    owner =
      try do
        GenServer.call(client, :owner)
      catch
        :exit, _ -> nil
      end

    if owner, do: NodeWire.Connection.call(owner, message, opts), else: {:error, :not_connected}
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
  Ends the current session and disables retries until `reconnect/1` is called.

  The server gets the reason `:client_shutdown`. The client's
  `c:NodeWire.Handler.handle_disconnect/3` doesn't run. Messages already sent get about a
  second to arrive, and this returns after that. If the session's own handler calls this,
  they get no time and the server gets no reason. Exits if the client is unavailable.
  """
  @spec disconnect(GenServer.server()) :: :ok
  def disconnect(client), do: GenServer.call(client, :disconnect)

  @doc """
  Ends any existing session as `disconnect/1` does, and starts a fresh asynchronous
  connection attempt.

  Re-enables attempts after `disconnect/1` or a permanent failure, and restarts the
  retry delay from its shortest. The configured
  automatic reconnect policy still applies to later failures. Exits if unavailable.
  """
  @spec reconnect(GenServer.server()) :: :ok
  def reconnect(client), do: GenServer.call(client, :reconnect)

  @doc false
  def init([c | _] = configs) do
    # So that terminate/2 runs when a supervisor stops the client.
    Process.flag(:trap_exit, true)

    {:ok,
     %{
       # One for each transport, in the order to try them
       configs: configs,
       c: c,
       # Those left in this attempt
       fallbacks: [],
       # Whether this transport connected, even if the handshake then failed
       reached: false,
       pid: nil,
       conn: nil,
       timer: nil,
       deadline: nil,
       generation: make_ref(),
       enabled: true,
       reason: nil,
       attempts: 0,
       connected_at: nil
     }, {:continue, :connect}}
  end

  @doc false
  def handle_continue(:connect, s), do: {:noreply, connect(s)}

  defp connect(s), do: connect(s, s.configs)

  defp connect(s, [c | fallbacks]) do
    {:ok, pid} = NodeWire.Session.start({c, nil, self()})
    Process.monitor(pid)
    s = %{s | c: c, fallbacks: fallbacks, reached: false}
    arm(%{s | pid: pid, conn: nil, reason: nil, connected_at: nil}, c.tls_timeout)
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

  def handle_call(:disconnect, {caller, _}, s) do
    end_session(s, caller, :killed)
    {:reply, :ok, %{s | enabled: false, generation: make_ref(), conn: nil}}
  end

  def handle_call(:reconnect, {caller, _}, s) do
    end_session(s, caller, :killed)
    {:reply, :ok, connect(%{s | enabled: true, generation: make_ref(), attempts: 0})}
  end

  @doc false
  def handle_info({:tls_connected, pid}, %{pid: pid} = s) do
    Process.cancel_timer(s.timer)
    {:noreply, arm(%{s | reached: true}, s.c.handshake_timeout)}
  end

  def handle_info({:session, pid, conn}, %{pid: pid} = s) do
    Process.cancel_timer(s.timer)
    connected_at = s.connected_at || System.monotonic_time(:millisecond)
    {:noreply, %{s | conn: conn, reason: nil, connected_at: connected_at}}
  end

  def handle_info({:deadline, ref}, %{deadline: ref, pid: pid, conn: nil} = s)
      when is_pid(pid) do
    Process.exit(pid, :kill)
    {:noreply, %{s | reason: :handshake_timeout}}
  end

  def handle_info({:failed, pid, reason}, %{pid: pid} = s), do: {:noreply, %{s | reason: reason}}

  def handle_info({:DOWN, _, :process, pid, _}, %{pid: pid} = s) do
    Process.cancel_timer(s.timer)
    conn = s.conn || NodeWire.Config.conn(s.c)
    s = %{s | pid: nil, conn: nil, reason: s.reason || :transport_closed}

    cond do
      s.enabled and fall_back?(s) ->
        NodeWire.Events.emit(:transport_fallback, conn, s.reason)
        {:noreply, connect(s, s.fallbacks)}

      s.enabled and s.c.reconnect[:enabled] and retry?(s.reason, s.c) ->
        attempt = attempts(s)
        NodeWire.Events.emit(:reconnect_scheduled, conn, s.reason)
        delay = retry_delay(attempt, s.c.reconnect)
        Process.send_after(self(), {:retry, s.generation}, delay)
        {:noreply, %{s | attempts: attempt + 1}}

      true ->
        {:noreply, s}
    end
  end

  def handle_info({:retry, gen}, %{generation: gen, pid: nil, enabled: true} = s),
    do: {:noreply, connect(s)}

  # Without trap_exit, this would have ended the client.
  def handle_info({:EXIT, _, reason}, s) when reason != :normal, do: {:stop, reason, s}

  def handle_info(_, s), do: {:noreply, s}

  defp end_session(%{pid: nil}, _, _), do: :ok

  # A session whose handler is calling can't finish until it has the answer.
  defp end_session(%{pid: pid, conn: conn}, caller, how) do
    if conn && caller != pid,
      do: NodeWire.Session.finish_all([pid], how),
      else: Process.exit(pid, :kill)
  end

  # Only if the server couldn't be reached. Another transport wouldn't help with a refused
  # certificate or login. Either the session or the deadline notices first that nothing answers.
  defp fall_back?(s),
    do: s.fallbacks != [] and not s.reached and s.reason in [:connect_failed, :handshake_timeout]

  # Only a policy stops retries: a client that gives up stays offline until
  # someone intervenes, even if the cause was temporary.
  defp retry?(reason, c) do
    key = if is_struct(reason, NodeWire.Error), do: reason.code, else: reason
    policy = Keyword.get(c.opts, :reconnect_policy, %{})
    Map.get(policy, key, :transient) == :transient
  end

  @doc false
  # Doubles from the initial delay up to interval_ms. The random half keeps clients
  # that lost the same server from all returning at once.
  def retry_delay(attempt, reconnect) do
    longest = reconnect[:interval_ms]
    delay = min(reconnect[:initial_interval_ms] * 2 ** min(attempt, 30), longest)
    shortest = max(div(delay, 2), 1)
    shortest + :rand.uniform(delay - shortest + 1) - 1
  end

  # Short-lived connections count as failures, so one that keeps crashing backs off.
  defp attempts(%{connected_at: at} = s) when is_integer(at) do
    lasted = System.monotonic_time(:millisecond) - at
    if lasted >= s.c.reconnect[:interval_ms], do: 0, else: s.attempts
  end

  defp attempts(s), do: s.attempts

  @doc false
  def terminate(_, s), do: end_session(s, nil, :stopped)

  @doc false
  def format_status(_), do: %{state: :redacted}
end
