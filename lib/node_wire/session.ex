defmodule NodeWire.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias NodeWire.{Control, Negotiation, Wire}

  @close_timeout_ms 1_000

  # A session gets this long to deliver what was sent, and to notice that it should.
  @finish_timeout_ms @close_timeout_ms + 500

  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)
  def start(arg), do: GenServer.start(__MODULE__, arg)

  @doc """
  Tells the peers that this side is leaving, and ends the sessions once the peers have
  received what was sent. Kills those that take too long. With `:stopped`, their handlers'
  `handle_disconnect/3` runs, with `:killed` it doesn't. Returns when all have ended.
  """
  def finish_all(pids, how) do
    monitors =
      for pid <- pids, into: %{} do
        ref = Process.monitor(pid)
        send(pid, {:nw_finish, how})
        {ref, pid}
      end

    timer = Process.send_after(self(), {:nw_finish_timeout, monitors}, @finish_timeout_ms)
    await_finished(monitors, monitors)
    Process.cancel_timer(timer)

    receive do
      {:nw_finish_timeout, ^monitors} -> :ok
    after
      0 -> :ok
    end
  end

  defp await_finished(left, _) when map_size(left) == 0, do: :ok

  defp await_finished(left, all) do
    receive do
      {:DOWN, ref, :process, _, _} when is_map_key(left, ref) ->
        await_finished(Map.delete(left, ref), all)

      {:nw_finish_timeout, ^all} ->
        for {_, pid} <- left, do: Process.exit(pid, :kill)
        await_finished(left, all)
    end
  end

  def init({c, registry, manager}) do
    if manager, do: Process.monitor(manager)
    {:ok, admission} = NodeWire.Admission.start_link(self(), c.limits)

    conn = %{NodeWire.Config.conn(c) | id: make_ref(), owner: self(), admission: admission}

    s = %{
      c: c,
      registry: registry,
      manager: manager,
      conn: conn,
      link: nil,
      # The last frame to send when the link closes. Errors leave it nil, which closes at once.
      goodbye: nil,
      app: nil,
      timers: %{},
      # Passes through the mailbox since the receive timeout, without a heartbeat.
      silence_checks: 0,
      negotiated: false,
      lanes_allowed: false,
      # Whether the peer knows calls
      calls?: false,
      # Calls waiting for a reply, by number: the caller and the reply's name.
      calls: %{},
      # Their numbers, by the callers' monitors
      callers: %{},
      last_call: 0,
      # Unfinished sends by ref. `from` and `token` are nil for a handler's own sends.
      pending: %{},
      # {messages, bytes} of a handler's own unfinished sends, by lane and as :total.
      own: %{},
      # Transport events not handled yet. Empty between messages.
      events: [],
      # Callers whose sends closed the connection, with their errors.
      failed: []
    }

    if manager, do: {:ok, s, {:continue, :connect}}, else: {:ok, s}
  end

  # The last message and the log hold payloads and keys.
  def format_status(status) do
    Map.new(status, fn
      {k, _} when k in [:state, :message, :log] -> {k, :redacted}
      kept -> kept
    end)
  end

  # Follows every callback whose actions may have held back frames.
  def handle_continue(:events, s), do: events(s)

  def handle_continue(:connect, s) do
    guarded(s, fn ->
      case s.c.transport_module.connect(s.c) do
        {:ok, link} ->
          NodeWire.Events.emit(:tls_connected, s.conn)
          send(s.manager, {:tls_connected, self()})
          s = %{s | link: link}

          case client_handshake(s) do
            {:ok, s} -> {:noreply, s, {:continue, :events}}
            {:error, r, s} -> stop(r, s)
          end

        {:error, reason} ->
          stop(reason, s)
      end
    end)
  end

  def handle_call({:bootstrap, link}, {worker, _} = from, s) do
    Process.link(worker)
    s = %{s | link: link}
    NodeWire.Events.emit(:tls_connected, s.conn)

    guarded(s, fn ->
      case server_handshake(s) do
        {:ok, s} ->
          {:reply, :ok, s, {:continue, :events}}

        {:error, r, s} ->
          # The worker needn't wait for the close.
          GenServer.reply(from, {:error, r})
          stop(r, rejection(s, r))
      end
    end)
  end

  def handle_call(:connection, _, s), do: {:reply, s.conn, s}

  def handle_call({:admitted, token, queued_at, request}, from, s) do
    case NodeWire.Admission.accept(s.conn.admission, token) do
      :ok ->
        admitted(request, token, queued_at, from, s)

      error ->
        {:reply, error, s}
    end
  end

  def handle_call({:send, _, _}, _, %{negotiated: false} = s),
    do: {:reply, {:error, :not_connected}, s}

  def handle_call({:close, id, reason}, _, %{conn: %{id: id}} = s) do
    {reason, s} = goodbye(s, reason)
    {:stop, :normal, :ok, cleanup(reason, s)}
  end

  def handle_call(_, _, s), do: {:reply, {:error, :stale_connection}, s}

  # From finish_all/2. The client or server waits, so that no successor is refused because this
  # connection still has its identity.
  def handle_info({:nw_finish, :stopped}, s), do: stop(:transport_closed, leave(s))

  def handle_info({:nw_finish, :killed}, s) do
    close_admission(s)
    {:stop, :normal, s |> leave() |> answer_callers() |> close()}
  end

  # The client was killed or crashed. A supervisor may already be starting the next one.
  def handle_info({:DOWN, _, :process, manager, _}, %{manager: manager} = s),
    do: stop(:transport_closed, s)

  # A caller that has gone or given up. A reply that still comes is ignored.
  def handle_info({:DOWN, monitor, :process, _, _}, %{callers: callers} = s)
      when is_map_key(callers, monitor),
      do: {:noreply, s |> end_call(callers[monitor], :caller_gone) |> elem(1)}

  def handle_info({:nw_call_timeout, number}, s),
    do: {:noreply, s |> end_call(number, :timeout) |> elem(1)}

  def handle_info({:nw_timer, kind, token}, s) do
    if s.timers[kind] && elem(s.timers[kind], 0) == token do
      case kind do
        :readiness ->
          stop(:readiness_timeout, s)

        :receive_heartbeat when s.silence_checks == 2 ->
          stop(:heartbeat_timeout, s)

        # After a long callback, a heartbeat may be waiting behind this message, so look again
        # after the rest of the mailbox. Twice, because another handler's wait can move the
        # heartbeat from the mailbox to the transport, which then returns it behind the first.
        :receive_heartbeat ->
          {:noreply, timer(%{s | silence_checks: s.silence_checks + 1}, kind, 0)}

        :send_heartbeat ->
          case send_control(s, Control.encode(:heartbeat, nil)) do
            {:ok, s} -> {:noreply, timer(s, kind, s.c.heartbeat[:send_interval_ms])}
            {:error, _, s} -> stop(:transport_closed, s)
          end
      end
    else
      {:noreply, s}
    end
  end

  def handle_info({:nodewire_app, id, token, queued_at, message}, %{conn: %{id: id}} = s) do
    queue_wait(s, queued_at)

    try do
      app_info(message, s)
    after
      NodeWire.Admission.release(s.conn.admission, token)
    end
  end

  def handle_info(message, s) do
    case s.link && s.c.transport_module.handle_message(message, s.link) do
      {events, link} -> events(%{s | link: link, events: events})
      # Reserved messages here are left over from an old connection or timer.
      _ -> if reserved_message?(message, s), do: {:noreply, s}, else: app_info(message, s)
    end
  end

  defp events(%{events: []} = s), do: {:noreply, s}

  defp events(%{events: [{:frame, frame} | rest]} = s) do
    s = %{s | events: rest}

    guarded(s, fn ->
      case incoming(s, frame) do
        {:ok, s} ->
          events(next(s))

        {:error, r, s} ->
          NodeWire.Events.emit(:frame_rejected, s.conn, NodeWire.Events.reason(r))
          stop(r, s)
      end
    end)
  end

  defp events(%{events: [event | rest]} = s) do
    case notice(%{s | events: rest}, event) do
      {:ok, s} -> events(s)
      {:error, r, s} -> stop(r, s)
    end
  end

  # Every event but a frame can be handled while a callback's actions wait.
  defp notice(s, {:closed, reason}), do: {:error, reason, s}
  defp notice(s, {:sent, ref}), do: noticed(settle(s, ref, :sent))
  defp notice(s, {:send_failed, ref}), do: noticed(settle(s, ref, :failed))

  defp noticed({:ok, s}), do: {:ok, s}
  defp noticed({:fatal, r, s}), do: {:error, send_failure(r, s), s}

  # The peer's reason, if its CLOSE was held while a handler waited.
  defp held_close(s) do
    Enum.find_value(s.events, fn event ->
      with {:frame, frame} <- event,
           {:ok, 1, _, _} <- Wire.decode(frame, s.c.limits[:max_packet_bytes]),
           {:ok, :close, %{"reason" => reason}} <- control(s, frame) do
        Control.decode_close_reason(reason)
      else
        _ -> nil
      end
    end)
  end

  # The connection is closing, but these callers' writes are known to have failed.
  defp fail(s) do
    for {:send_failed, ref} <- s.events, reduce: %{s | events: []} do
      s ->
        case settle(s, ref, :failed) do
          {:ok, s} -> s
          {:fatal, _, s} -> s
        end
    end
  end

  # Blocks while the handler's own sends exceed the lane's limits or the connection's,
  # because they don't pass through admission. Frames wait for the callback to finish.
  defp drain(s, lane) do
    if overfull?(s, lane) do
      case Enum.split_while(s.events, &match?({:frame, _}, &1)) do
        {_, []} ->
          {events, link} = keeping(s, fn -> s.c.transport_module.await(s.link) end)
          drain(%{s | link: link, events: s.events ++ events}, lane)

        {frames, [event | rest]} ->
          with {:ok, s} <- notice(%{s | events: frames ++ rest}, event), do: drain(s, lane)
      end
    else
      {:ok, s}
    end
  end

  defp overfull?(s, lane) do
    over?(s, :total, :max_pending_messages, :max_pending_bytes) or
      over?(s, lane, :max_lane_pending_messages, :max_lane_pending_bytes)
  end

  defp over?(s, key, max_messages, max_bytes) do
    {messages, bytes} = Map.get(s.own, key, {0, 0})
    messages > s.c.limits[max_messages] or bytes > s.c.limits[max_bytes]
  end

  # Adds (1) or removes (-1) a handler's own send.
  defp count_own(s, %{from: nil, lane: lane, bytes: size}, n) do
    own =
      for key <- [:total, lane], reduce: s.own do
        own ->
          {messages, bytes} = Map.get(own, key, {0, 0})

          if messages + n == 0,
            do: Map.delete(own, key),
            else: Map.put(own, key, {messages + n, bytes + n * size})
      end

    %{s | own: own}
  end

  defp count_own(s, _, _), do: s

  defp reserved_message?(message, _)
       when is_tuple(message) and tuple_size(message) > 0 and
              elem(message, 0) in [:nodewire_app, :nw_timer, :nw_finish, :nw_call_timeout],
       do: true

  defp reserved_message?(message, s), do: s.c.transport_module.own_message?(message)

  defp app_info(message, s) do
    guarded(s, fn ->
      case callback(s, :handle_info, [message, s.conn, s.app]) do
        {:ok, s} -> {:noreply, s, {:continue, :events}}
        {:error, r, s} -> stop(r, s)
      end
    end)
  end

  defp admitted(
         {:notify, id, message},
         token,
         queued_at,
         _,
         %{conn: %{id: id}, negotiated: true} = s
       ) do
    if reserved_message?(message, s) do
      NodeWire.Admission.release(s.conn.admission, token)
    else
      send(self(), {:nodewire_app, id, token, queued_at, message})
    end

    {:reply, :ok, s}
  end

  defp admitted({:send, message, opts}, token, queued_at, from, %{negotiated: true} = s) do
    queue_wait(s, queued_at)

    # Callback exceptions after a write must always be reported as ambiguous.
    result =
      try do
        # Elements that aren't pairs are ignored.
        key = for {:key, key} <- opts, do: {:key, key}
        tag = for {:on_sent, tag} <- opts, do: {:tag, tag}
        outgoing(s, message, key ++ tag, {from, token})
      rescue
        _ -> callback_failed(s, from)
      catch
        _, _ -> callback_failed(s, from)
      end

    sent(result, token, s)
  end

  defp admitted({:reply, number, message, opts}, token, queued_at, from, %{negotiated: true} = s) do
    queue_wait(s, queued_at)
    key = for {:key, key} <- opts, do: {:key, key}
    s |> outgoing(message, [number: {:reply, number}] ++ key, {from, token}) |> sent(token, s)
  end

  defp admitted(
         {:call, {name, _} = message, opts},
         token,
         queued_at,
         from,
         %{negotiated: true} = s
       ) do
    queue_wait(s, queued_at)
    replies = s.conn.protocol.__nodewire__(:replies)

    cond do
      not is_map_key(replies, name) ->
        sent({:error, {:invalid_outbound, :no_reply_declared}}, token, s)

      not s.calls? ->
        sent({:error, :not_supported}, token, s)

      map_size(s.calls) >= s.c.limits[:max_calls] ->
        sent({:error, :busy}, token, s)

      true ->
        {number, calling} = start_call(s, name, replies[name], from, opts[:timeout_ms])
        key = for {:key, key} <- opts, do: {:key, key}

        case outgoing(calling, message, [number: {:call, number}] ++ key, {from, token}) do
          {:error, _} = error ->
            {_, s} = forget_call(calling, number)
            sent(error, token, s)

          result ->
            sent(result, token, calling)
        end
    end
  end

  defp admitted({:call, _, _}, token, _, _, %{negotiated: true} = s),
    do: sent({:error, {:invalid_outbound, :invalid_message}}, token, s)

  defp admitted(request, token, queued_at, from, s) do
    queue_wait(s, queued_at)

    try do
      handle_call(request, from, s)
    after
      NodeWire.Admission.release(s.conn.admission, token)
    end
  end

  defp sent({:error, r}, token, s) do
    NodeWire.Admission.release(s.conn.admission, token)
    {:reply, {:error, r}, s}
  end

  defp sent({:fatal, r, s}, _, _), do: stop(send_failure(r, s), s)
  # settle/3 replies, or the reply to a call does.
  defp sent({_, s}, _, _), do: {:noreply, s}

  defp start_call(s, name, reply, {caller, _} = from, timeout) do
    number = s.last_call + 1
    monitor = Process.monitor(caller)

    # The caller has stopped waiting by then.
    timer =
      if is_integer(timeout), do: Process.send_after(self(), {:nw_call_timeout, number}, timeout)

    call = %{
      from: from,
      type: name,
      reply: reply,
      monitor: monitor,
      timer: timer,
      started: System.monotonic_time()
    }

    calls = Map.put(s.calls, number, call)
    {number, %{s | calls: calls, callers: Map.put(s.callers, monitor, number), last_call: number}}
  end

  defp forget_call(s, number) do
    case Map.pop(s.calls, number) do
      {nil, _} ->
        {nil, s}

      {call, calls} ->
        Process.demonitor(call.monitor, [:flush])
        if call.timer, do: Process.cancel_timer(call.timer)
        {call, %{s | calls: calls, callers: Map.delete(s.callers, call.monitor)}}
    end
  end

  # The reason is nil if a reply came.
  defp end_call(s, number, reason) do
    {call, s} = forget_call(s, number)

    if call do
      duration = System.monotonic_time() - call.started
      metadata = %{message_type: call.type}
      NodeWire.Events.emit(:call_finished, s.conn, reason, %{duration: duration}, metadata)
    end

    {call, s}
  end

  defp callback_failed(s, from) do
    reason = {:outcome_unknown, :callback_failed}
    {:fatal, reason, %{s | failed: [{from, reason} | s.failed]}}
  end

  defp queue_wait(s, queued_at) do
    {:message_queue_len, depth} = Process.info(self(), :message_queue_len)

    NodeWire.Events.emit(:queue_wait, s.conn, nil, %{
      duration: System.monotonic_time() - queued_at,
      queue_depth: depth
    })
  end

  defp server_handshake(s) do
    NodeWire.Events.emit(:handshake_started, s.conn)

    # The worker kills the session after handshake_timeout, so give the reason just before.
    timeout = s.c.handshake_timeout - min(div(s.c.handshake_timeout, 10), 100)

    case recv_control(s, timeout) do
      {:ok, frame, s} -> hello(s, frame)
      {:error, :timeout, s} -> {:error, :handshake_timeout, s}
      {:error, _, s} -> {:error, :invalid_handshake, s}
    end
  end

  defp hello(s, frame) do
    with {:ok, :hello, hello} <- Control.decode(frame, s.c.limits[:max_handshake_packet_bytes]),
         {:ok, {m, caps}} <- Negotiation.select(s.c.protocols, hello, s.c.required),
         {:ok, app} <- invoke(s, :init, [s.c.args]) do
      s = %{s | app: app, conn: peer(s)}

      case invoke(s, :authenticate, [hello["credentials"], s.conn, app]) do
        accepted when elem(accepted, 0) == :ok ->
          {identity, app, metadata} = authenticated(accepted)

          if Control.identity?(identity) and is_map(metadata) do
            s = selected(%{s | app: app}, m, caps, identity)
            s = put_in(s.conn.metadata, metadata)

            case GenServer.call(s.registry, {:claim, s.conn}) do
              :ok ->
                accept =
                  Map.merge(Negotiation.offer(m), %{
                    "protocol" => m.protocol_id(),
                    "identity" => identity,
                    "capabilities" => caps
                  })

                case send_control(s, Control.encode(:accept, accept)) do
                  {:ok, s} -> negotiated(s)
                  {:error, _, s} -> {:error, :transport_closed, s}
                end

              {:error, r} ->
                {:error, r, s}
            end
          else
            {:error, :authentication_failed, s}
          end

        _ ->
          {:error, :authentication_failed, s}
      end
    else
      {:error, r} when r in [:incompatible_protocol, :missing_capabilities] -> {:error, r, s}
      _ -> {:error, :invalid_handshake, s}
    end
  end

  defp authenticated({:ok, identity, app}), do: {identity, app, %{}}

  defp authenticated({:ok, identity, app, options}) when is_list(options),
    do: {identity, app, Keyword.get(options, :metadata, %{})}

  defp authenticated(_), do: {nil, nil, nil}

  defp client_handshake(s) do
    NodeWire.Events.emit(:handshake_started, s.conn)
    s = %{s | conn: peer(s)}

    with {:ok, app} <- invoke(s, :init, [s.c.args]),
         {:ok, credentials, app} <- invoke(%{s | app: app}, :handshake_data, [s.conn, app]) do
      hello = Negotiation.hello(s.c.protocols, s.c.required, credentials)
      s = %{s | app: app}

      with true <- Control.valid?(:hello, hello),
           frame = Control.encode(:hello, hello),
           true <- byte_size(frame) <= s.c.limits[:max_handshake_packet_bytes],
           {:ok, s} <- send_control(s, frame),
           {:ok, frame, s} <- recv_control(s, s.c.handshake_timeout) do
        case Control.decode(frame, s.c.limits[:max_handshake_packet_bytes]) do
          {:ok, :accept, accept} ->
            case Negotiation.accept(s.c.protocols, accept, s.c.required) do
              {:ok, {m, caps}} -> negotiated(selected(s, m, caps, accept["identity"]))
              {:error, r} -> {:error, r, s}
            end

          {:ok, :reject, reject} ->
            {:error, reject_reason(reject["code"]), s}

          _ ->
            {:error, :invalid_handshake, s}
        end
      else
        {:error, :timeout, s} -> {:error, :handshake_timeout, s}
        {:error, :closed, s} -> {:error, :transport_closed, s}
        {:error, _, s} -> {:error, :invalid_handshake, s}
        false -> {:error, :invalid_handshake, s}
      end
    else
      _ -> {:error, :application_rejected, s}
    end
  end

  defp reject_reason(code) do
    Enum.find(
      [
        :invalid_handshake,
        :incompatible_protocol,
        :missing_capabilities,
        :authentication_failed,
        :duplicate_identity,
        :server_busy,
        :handshake_timeout,
        :internal_error
      ],
      :invalid_handshake,
      &(Atom.to_string(&1) == code)
    )
  end

  defp send_control(s, frame) do
    case s.c.transport_module.send_control(s.link, frame) do
      {:ok, link} -> {:ok, %{s | link: link}}
      {:error, reason, link} -> {:error, reason, %{s | link: link}}
    end
  end

  defp recv_control(s, timeout) do
    case s.c.transport_module.recv_control(s.link, timeout) do
      {:ok, frame, link} -> {:ok, frame, %{s | link: link}}
      {:error, reason, link} -> {:error, reason, %{s | link: link}}
    end
  end

  defp next(s), do: %{s | link: s.c.transport_module.next(s.link)}

  defp peer(s) do
    case s.c.transport_module.peername(s.link) do
      {:ok, {address, port}} -> %{s.conn | peer: %{address: address, port: port}}
      _ -> s.conn
    end
  end

  defp selected(s, m, caps, identity) do
    {calls?, caps} = Negotiation.split_calls(caps)

    conn = %{
      s.conn
      | identity: identity,
        protocol: m,
        protocol_version: m.version(),
        capabilities: caps,
        phase: s.c.initial
    }

    %{s | conn: conn, calls?: calls?}
  end

  defp negotiated(s) do
    NodeWire.Events.emit(:handshake_accepted, s.conn)
    s = %{s | negotiated: true, link: s.c.transport_module.activate(s.link)}

    s =
      if s.conn.phase == s.c.ready,
        do: enter_ready(s),
        else: timer(s, :readiness, s.c.readiness_timeout)

    s =
      timer(s, :send_heartbeat, s.c.heartbeat[:send_interval_ms])
      |> timer(:receive_heartbeat, s.c.heartbeat[:receive_timeout_ms])

    publish(s, :connected)
    if s.conn.phase == s.c.ready, do: publish(s, :ready)

    case callback(s, :handle_negotiated, [s.conn, s.app]) do
      {:ok, s} -> {:ok, next(s)}
      error -> error
    end
  end

  defp publish(s, event) do
    if event != :updated, do: NodeWire.Events.emit(event, s.conn)
    if event == :ready, do: NodeWire.Events.emit(:application_ready, s.conn)
    if s.registry, do: GenServer.call(s.registry, {:publish, s.conn, event})
    if s.manager, do: send(s.manager, {:session, self(), s.conn})
    :ok
  end

  defp incoming(s, frame) do
    case Wire.decode(frame, s.c.limits[:max_packet_bytes]) do
      {:ok, 1, _, _} ->
        case control(s, frame) do
          {:ok, :heartbeat, nil} ->
            s = %{s | silence_checks: 0}
            {:ok, timer(s, :receive_heartbeat, s.c.heartbeat[:receive_timeout_ms])}

          {:ok, :close, %{"reason" => reason}} ->
            {:error, Control.decode_close_reason(reason), s}

          _ ->
            {:error, :malformed_control, s}
        end

      {:ok, 2, id, data} ->
        with {:ok, name} <- received(s, id, frame),
             {:ok, payload} <- decode_message(s, name, data),
             do: callback(s, :handle_message, [{name, payload}, s.conn, s.app])

      {:ok, 3, id, {number, data}} when s.calls? ->
        with {:ok, name} <- received(s, id, frame), do: called(s, name, number, data)

      {:ok, 4, id, {number, data}} when s.calls? ->
        with {:ok, name} <- received(s, id, frame), do: replied(s, name, number, data)

      {:ok, 5, _, {number, <<>>}} when s.calls? ->
        {call, s} = end_call(s, number, :not_supported)
        if call, do: GenServer.reply(call.from, {:error, :not_supported})
        {:ok, s}

      _ ->
        {:error, :invalid_frame, s}
    end
  end

  # The name of an incoming message, if it is allowed.
  defp received(s, id, frame) do
    case Enum.find(s.conn.protocol.message_types(), fn {_, code} -> code == id end) do
      {name, ^id} ->
        NodeWire.Events.emit(
          :message_received,
          s.conn,
          nil,
          %{bytes: byte_size(frame)},
          message_metadata(s, name)
        )

        if name in s.c.phases[s.conn.phase].incoming,
          do: {:ok, name},
          else: failure(s, :phase, :message_not_allowed)

      nil ->
        failure(s, :phase, :unknown_message)
    end
  end

  defp called(s, name, number, data) do
    case s.conn.protocol.__nodewire__(:replies) do
      %{^name => reply} ->
        if function_exported?(s.c.handler, :handle_call, 4) do
          with {:ok, payload} <- decode_message(s, name, data),
               from = {s.conn, number, reply},
               do: callback(s, :handle_call, [{name, payload}, from, s.conn, s.app])
        else
          refuse(s, name, number)
        end

      _ ->
        refuse(s, name, number)
    end
  end

  defp refuse(s, name, number) do
    case transmit(s, Wire.refusal(number), name, :default, [], {nil, nil}) do
      {:fatal, r, s} -> {:error, send_failure(r, s), s}
      other -> other
    end
  end

  defp replied(s, name, number, data) do
    case s.calls do
      %{^number => %{reply: ^name}} ->
        # Until it is valid, the caller still counts as waiting.
        with {:ok, payload} <- decode_message(s, name, data) do
          {call, s} = end_call(s, number, nil)
          GenServer.reply(call.from, {:ok, payload})
          {:ok, s}
        end

      %{^number => _} ->
        failure(s, :validation, :unexpected_reply)

      # The caller didn't wait for it.
      _ ->
        {:ok, s}
    end
  end

  defp control(s, frame), do: Control.decode(frame, s.c.limits[:max_control_packet_bytes])

  defp decode_message(s, name, data) do
    case NodeWire.Codec.decode(s.conn.protocol.codec(), data) do
      {:ok, payload} ->
        case validate(s, name, payload) do
          {:ok, validated} -> {:ok, validated}
          {:error, reason} -> failure(s, :validation, reason)
          _ -> failure(s, :validation, :invalid_callback_return)
        end

      {:error, reason} ->
        failure(s, :decode, reason)
    end
  end

  # The protocol's own validation comes first. The handler's default leaves it at that.
  defp validate(s, name, payload) do
    handler =
      &invoke(s, :validate_message, [name, &1, s.conn, s.app], %{message_type: name})

    case NodeWire.Protocol.validate(s.conn.protocol, name, payload) do
      :none ->
        handler.(payload)

      {:ok, payload} ->
        with {:error, :unvalidated_message} <- handler.(payload), do: {:ok, payload}

      error ->
        error
    end
  end

  defp failure(s, stage, reason) do
    code = if is_atom(reason), do: reason, else: :application_rejected
    error = %NodeWire.Error{stage: stage, code: code, connection_id: s.conn.id}
    {:error, error, s}
  end

  # {:ok, s} when written, {:pending, s} when settle/3 will run later. Without a caller,
  # also waits while its limits are exceeded.
  defp outgoing(s, message, opts, caller \\ {nil, nil})

  defp outgoing(s, {name, payload}, opts, {from, token}) do
    policy = s.c.phases[s.conn.phase]
    lane = NodeWire.Protocol.lane(s.conn.protocol, name, opts)

    cond do
      not Map.has_key?(s.conn.protocol.message_types(), name) ->
        {:error, {:invalid_outbound, :unknown_message}}

      match?({:error, _}, lane) ->
        {:error, {:invalid_outbound, :key_not_supported}}

      name not in policy.outgoing ->
        r =
          if s.conn.phase != s.c.ready and name in s.c.phases[s.c.ready].outgoing,
            do: :not_ready,
            else: {:message_not_allowed, s.conn.phase}

        {:error, r}

      true ->
        # Everything sent outside the ready phase is ordered.
        lane = if s.conn.phase == s.c.ready, do: elem(lane, 1), else: :default

        with {:ok, payload} <- validate_outbound(s, name, payload),
             {:ok, frame} <- encode_outbound(s, name, payload),
             :ok <- check_outbound(s, name, payload, frame),
             frame = numbered(frame, opts[:number]),
             :ok <- check_frame_size(s, frame) do
          transmit(s, frame, name, lane, opts, {from, token})
        else
          {:error, reason} ->
            error =
              case reason do
                %NodeWire.Error{} = error ->
                  %{NodeWire.Events.reason(error) | connection_id: s.conn.id}

                code ->
                  %NodeWire.Error{
                    stage: :outgoing_validation,
                    code: safe_reason(code),
                    connection_id: s.conn.id
                  }
              end

            {:error, {:invalid_outbound, error}}

          _ ->
            {:error, {:invalid_outbound, :invalid_payload}}
        end
    end
  end

  defp outgoing(_, _, _, _), do: {:error, {:invalid_outbound, :invalid_message}}

  defp transmit(s, frame, name, lane, opts, {from, token}) do
    NodeWire.Events.emit(:send_attempted, s.conn)
    ref = make_ref()

    send = %{
      from: from,
      # The caller then waits for more than the write.
      call?: match?({:call, _}, opts[:number]),
      tag: Keyword.fetch(opts, :tag),
      token: token,
      lane: lane,
      bytes: byte_size(frame),
      started: System.monotonic_time(),
      type: name
    }

    {result, link} = s.c.transport_module.send_message(s.link, lane, ref, frame)
    s = %{s | link: link, pending: Map.put(s.pending, ref, send)}
    s = count_own(s, send, 1)

    case result do
      :ok -> settle(s, ref, :sent)
      :pending when from == nil -> drain(s, lane)
      :pending -> {:pending, s}
      :error -> settle(s, ref, :failed)
    end
  end

  defp numbered(frame, nil), do: frame
  defp numbered(frame, {kind, number}), do: Wire.number(frame, kind, number)

  # The protocol's validation, applied to what the receiver will see. Otherwise the receiver
  # would close the connection.
  defp check_outbound(s, name, payload, frame) do
    protocol = s.conn.protocol

    with true <- name in protocol.__nodewire__(:validated),
         {:ok, payload} <- received_form(protocol, payload, frame),
         {:ok, _} <- NodeWire.Protocol.validate(protocol, name, payload) do
      :ok
    else
      false -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp received_form(protocol, payload, frame) do
    if protocol.codec() == :erlang_term do
      {:ok, payload}
    else
      with {:ok, {_, payload}} <- protocol.decode(frame), do: {:ok, payload}
    end
  end

  # Finishes a send: {:ok, s}, or {:fatal, reason, s} if the connection must close.
  defp settle(s, ref, result) do
    case Map.pop(s.pending, ref) do
      {nil, _} ->
        {:ok, s}

      {send, pending} ->
        %{s | pending: pending} |> count_own(send, -1) |> settle_send(send, result)
    end
  end

  defp settle_send(s, send, result) do
    metadata = message_metadata(s, send.type)
    measured = Map.put(metadata, :bytes, send.bytes)
    NodeWire.Events.finished(:socket_write, s.conn, measured, send.started)

    result =
      if result == :sent do
        NodeWire.Events.emit(:send_accepted, s.conn, nil, %{bytes: send.bytes}, metadata)
        commit_sent(s, send.tag)
      else
        NodeWire.Events.emit(:send_ambiguous, s.conn, :write_failed)
        {:fatal, {:outcome_unknown, :write_failed}, s}
      end

    if send.token, do: NodeWire.Admission.release(s.conn.admission, send.token)

    case {result, send.from} do
      {_, nil} ->
        result

      {{:ok, _}, _} when send.call? ->
        result

      {{:ok, _}, from} ->
        GenServer.reply(from, :ok)
        result

      # Answered by cleanup/2, so that a caller who retries can't reach this connection.
      {{:fatal, r, s}, from} ->
        {:fatal, r, %{s | failed: [{from, r} | s.failed]}}
    end
  end

  # Only the declared order: a key may be sensitive.
  defp message_metadata(s, name),
    do: %{message_type: name, order: s.conn.protocol.message_order()[name]}

  defp encode_outbound(s, name, payload) do
    case s.conn.protocol.encode({name, payload}) do
      {:ok, frame} ->
        {:ok, frame}

      {:error, code} ->
        {:error,
         %NodeWire.Error{stage: :encode, code: safe_reason(code), connection_id: s.conn.id}}
    end
  end

  defp check_frame_size(s, frame) do
    if byte_size(frame) <= s.c.limits[:max_packet_bytes] do
      :ok
    else
      {:error, %NodeWire.Error{stage: :encode, code: :packet_too_large, connection_id: s.conn.id}}
    end
  end

  defp commit_sent(s, :error), do: {:ok, s}

  defp commit_sent(s, {:ok, tag}) do
    result =
      try do
        invoke(s, :handle_sent, [tag, s.conn, s.app])
      rescue
        _ -> :failed
      catch
        _, _ -> :failed
      end

    case result do
      {:noreply, app} ->
        {:ok, %{s | app: app}}

      _ ->
        NodeWire.Events.emit(:send_ambiguous, s.conn, :post_send_failed)
        {:fatal, {:outcome_unknown, :post_send_failed}, finish(s, result)}
    end
  end

  defp validate_outbound(s, name, payload) do
    try do
      invoke(s, :validate_outgoing, [name, payload, s.conn, s.app], %{message_type: name})
    rescue
      error in NodeWire.Error -> {:error, error}
      _ -> {:error, :invalid_payload}
    catch
      _, _ -> {:error, :invalid_payload}
    end
  end

  defp callback(s, f, args) do
    metadata =
      case args do
        [{name, _} | _] when f in [:handle_message, :handle_call] -> %{message_type: name}
        _ -> %{}
      end

    case invoke(s, f, args, metadata) do
      {:noreply, app} ->
        {:ok, %{s | app: app}}

      {:noreply, app, actions} when is_list(actions) ->
        if valid_actions?(actions, s),
          do: actions(%{s | app: app}, actions),
          else: {:error, :invalid_actions, s}

      {:reply, payload, app} when f == :handle_call ->
        actions(%{s | app: app}, [reply_action(args, payload)])

      {:reply, payload, app, actions} when f == :handle_call and is_list(actions) ->
        if valid_actions?(actions, s),
          do: actions(%{s | app: app}, [reply_action(args, payload) | actions]),
          else: {:error, :invalid_actions, s}

      {:stop, reason, app} ->
        policy = Keyword.get(s.c.opts, :reconnect_policy, %{})

        reason =
          if is_atom(reason) and Map.has_key?(policy, reason),
            do: reason,
            else: :application_rejected

        {:error, reason, finish(%{s | app: app})}

      _ ->
        {:error, :invalid_callback, s}
    end
  end

  # Not one of the actions that a handler can return
  defp reply_action([_, {_, number, reply} | _], payload),
    do: {:nw_reply, number, {reply, payload}}

  defp invoke(s, callback, args, metadata \\ %{}) do
    NodeWire.Events.timed(:callback, s.conn, Map.put(metadata, :callback, callback), fn ->
      apply(s.c.handler, callback, args)
    end)
  rescue
    _ -> raise NodeWire.Error, stage: :callback, code: callback, connection_id: s.conn.id
  catch
    _, _ -> raise NodeWire.Error, stage: :callback, code: callback, connection_id: s.conn.id
  end

  defp valid_actions?(list, s) do
    result =
      Enum.with_index(list)
      |> Enum.reduce_while({:ok, s.conn.phase}, fn {action, index}, {:ok, phase} ->
        valid =
          case action do
            {:send, {n, _}} ->
              sendable?(s, phase, n)

            {:send, {n, _}, opts} ->
              send_options?(opts) and sendable?(s, phase, n)

            {:phase, p} ->
              p in s.c.phases[phase].next

            {:put_metadata, metadata} ->
              is_map(metadata) and not is_struct(metadata)

            {:close, _} ->
              index == length(list) - 1

            _ ->
              false
          end

        if valid do
          next =
            case action do
              {:phase, p} -> p
              _ -> phase
            end

          {:cont, {:ok, next}}
        else
          {:halt, :error}
        end
      end)

    result != :error
  end

  defp sendable?(s, phase, name),
    do: Map.has_key?(s.conn.protocol.message_types(), name) and name in s.c.phases[phase].outgoing

  defp send_options?(opts),
    do: Keyword.keyword?(opts) and Keyword.keys(opts) -- [:tag, :key] == []

  defp actions(s, []), do: {:ok, s}

  defp actions(s, [a | rest]) do
    case keeping(s, fn -> action(s, a) end) do
      {:ok, s} -> actions(s, rest)
      {:error, r} -> {:error, send_failure(r, s), s}
      {:fatal, r, s} -> {:error, send_failure(r, s), s}
      other -> other
    end
  end

  defp action(s, {:send, message}), do: outgoing(s, message, [])
  defp action(s, {:send, message, opts}), do: outgoing(s, message, opts)
  defp action(s, {:phase, next}), do: phase(s, next)

  defp action(s, {:put_metadata, metadata}) do
    s = update_in(s.conn.metadata, &Map.merge(&1, metadata))
    publish(s, :updated)
    {:ok, s}
  end

  defp action(s, {:nw_reply, number, message}),
    do: outgoing(s, message, number: {:reply, number})

  defp action(s, {:close, reason}) do
    {reason, s} = goodbye(s, reason)
    {:error, reason, s}
  end

  # Converts a send result into the reason for closing the connection. A failed
  # write means the link is gone, so clients must treat it as a transport loss.
  defp send_failure({:outcome_unknown, :write_failed}, _), do: :transport_closed
  defp send_failure({:outcome_unknown, _}, _), do: :send_failed
  defp send_failure({:invalid_outbound, %NodeWire.Error{} = error}, _), do: error

  defp send_failure({:invalid_outbound, code}, s),
    do: %NodeWire.Error{stage: :outgoing_validation, code: code, connection_id: s.conn.id}

  defp send_failure(reason, _), do: reason

  defp phase(s, next) do
    if next in s.c.phases[s.conn.phase].next do
      previous = s.conn.phase
      conn = %{s.conn | phase: next}

      case invoke(s, :handle_phase_change, [previous, next, conn, s.app]) do
        {:noreply, app} ->
          # publish/2 emits :phase_changed itself unless it announces :ready instead.
          if next == s.c.ready, do: NodeWire.Events.emit(:phase_changed, conn)
          s = %{s | conn: conn, app: app}
          s = if next == s.c.ready, do: cancel(s, :readiness), else: s
          s = ordering_point(s, previous, next)
          publish(s, if(next == s.c.ready, do: :ready, else: :phase_changed))
          {:ok, s}

        other ->
          {:error, :phase_callback_failed, finish(s, other)}
      end
    else
      {:error, :invalid_phase_transition, s}
    end
  end

  defp ordering_point(s, phase, phase), do: s
  defp ordering_point(%{c: %{ready: ready}} = s, _, ready), do: enter_ready(s)

  defp ordering_point(%{c: %{ready: ready}} = s, ready, _),
    do: %{s | link: s.c.transport_module.ordering_point(s.link, :leave)}

  defp ordering_point(s, _, _), do: s

  defp enter_ready(s) do
    link = s.c.transport_module.ordering_point(s.link, :enter)
    link = if s.lanes_allowed, do: link, else: s.c.transport_module.allow_lanes(link)
    %{s | link: link, lanes_allowed: true}
  end

  # The frame is sent by cleanup/2, because a transport may discard unsent data on close.
  defp goodbye(s, reason) do
    code = safe_close(reason)
    frame = Control.encode(:close, %{"reason" => code})
    {Control.decode_close_reason(code), %{s | goodbye: frame}}
  end

  # A peer that is still sending must be told. Without a CLOSE, its write would fail, and it
  # would drop what it hasn't handled yet.
  defp leave(%{negotiated: true} = s) do
    {_, s} = goodbye(s, if(s.c.role == :server, do: :server_shutdown, else: :client_shutdown))
    s
  end

  # The peer wouldn't understand a CLOSE yet.
  defp leave(s), do: s

  # The handler wants to stop, so nothing is wrong with the connection. As in leave/1, the
  # peer must be told.
  defp finish(s, {:stop, _, _}), do: finish(s)
  defp finish(s, _), do: s
  defp finish(s), do: s |> goodbye(:normal) |> elem(1)

  defp rejection(s, r)
       when r in [
              :authentication_failed,
              :duplicate_identity,
              :handshake_timeout,
              :incompatible_protocol,
              :missing_capabilities
            ],
       do: %{s | goodbye: Control.encode(:reject, %{"code" => Atom.to_string(r)})}

  defp rejection(s, _), do: s

  defp timer(s, _, nil), do: s

  defp timer(s, kind, ms) do
    s = cancel(s, kind)
    token = make_ref()
    ref = Process.send_after(self(), {:nw_timer, kind, token}, ms)
    %{s | timers: Map.put(s.timers, kind, {token, ref})}
  end

  defp cancel(s, kind) do
    case s.timers[kind] do
      {_, ref} -> Process.cancel_timer(ref)
      _ -> :ok
    end

    %{s | timers: Map.delete(s.timers, kind)}
  end

  defp safe_close(reason) when is_atom(reason), do: Control.close_reason(reason)
  defp safe_close(_), do: "protocol_error"
  defp safe_reason(r) when is_atom(r), do: r
  defp safe_reason(_), do: :internal_error

  defp guarded(s, fun) do
    keeping(s, fun)
  catch
    {:crashed, reason, s} -> stop(reason, s)
  end

  # Passes a crash to guarded/2 with this state, which it doesn't have if the crash
  # follows a wait. The innermost state is the latest.
  defp keeping(s, fun) do
    fun.()
  rescue
    error in NodeWire.Error -> throw({:crashed, error, s})
    _ -> throw({:crashed, :callback_failed, s})
  catch
    {:crashed, _, _} = crash -> throw(crash)
    _, _ -> throw({:crashed, :callback_failed, s})
  end

  defp stop(r, s) do
    {:stop, :normal, cleanup(r, s)}
  end

  defp cleanup(r, s) do
    r = if r == :transport_closed, do: held_close(s) || r, else: r
    s = fail(s)

    if not s.negotiated,
      do: NodeWire.Events.emit(:handshake_rejected, s.conn, NodeWire.Events.reason(r))

    release_identity(s, r)
    if r in [:heartbeat_timeout, :readiness_timeout], do: NodeWire.Events.emit(r, s.conn)
    NodeWire.Events.emit(:connection_closed, s.conn, NodeWire.Events.reason(r))
    if s.manager, do: send(s.manager, {:failed, self(), r})
    close_admission(s)
    # Closing may wait for the peer, and never settles a send.
    s = s |> answer_callers() |> close()

    try do
      if s.app, do: invoke(s, :handle_disconnect, [r, s.conn, s.app])
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end

    s
  end

  defp answer_callers(s) do
    for {from, r} <- s.failed, do: GenServer.reply(from, {:error, r})

    for {_, %{from: from, call?: false}} when from != nil <- s.pending,
        do: GenServer.reply(from, {:error, {:outcome_unknown, :connection_lost}})

    failed = Enum.map(s.failed, &elem(&1, 0))

    s =
      for {number, %{from: from}} <- s.calls, reduce: s do
        s ->
          if from not in failed,
            do: GenServer.reply(from, {:error, {:outcome_unknown, :connection_lost}})

          s |> end_call(number, :connection_lost) |> elem(1)
      end

    %{s | pending: %{}, failed: []}
  end

  # New requests get :stale_connection from here on.
  defp close_admission(s) do
    GenServer.stop(s.conn.admission, :normal)
  catch
    :exit, _ -> :ok
  end

  defp close(%{link: nil} = s), do: s

  defp close(s) do
    s.c.transport_module.close(s.link, s.goodbye, @close_timeout_ms)
    %{s | link: nil}
  end

  defp release_identity(%{registry: nil}, _reason), do: :ok

  defp release_identity(s, reason) do
    GenServer.call(s.registry, {:release, s.conn, NodeWire.Events.reason(reason)})
  catch
    :exit, _ -> :ok
  end

  def terminate(_, s), do: close(s)
end
