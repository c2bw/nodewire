defmodule NodeWire.Session do
  @moduledoc false
  use GenServer, restart: :temporary
  alias NodeWire.{Control, Negotiation, Wire}
  def start_link(arg), do: GenServer.start_link(__MODULE__, arg)
  def start(arg), do: GenServer.start(__MODULE__, arg)

  def init({c, registry, manager}) do
    if manager, do: Process.monitor(manager)
    {:ok, admission} = NodeWire.Admission.start_link(self(), c.limits)

    conn = %NodeWire.Conn{
      id: make_ref(),
      owner: self(),
      admission: admission,
      role: c.role,
      endpoint: NodeWire.Config.endpoint(c)
    }

    s = %{
      c: c,
      registry: registry,
      manager: manager,
      conn: conn,
      socket: nil,
      app: nil,
      timers: %{},
      negotiated: false
    }

    if manager, do: {:ok, s, {:continue, :connect}}, else: {:ok, s}
  end

  def format_status(_), do: %{state: :redacted}

  def handle_continue(:connect, s) do
    guarded(s, fn ->
      host = Keyword.fetch!(s.c.transport, :host) |> to_charlist()

      options =
        NodeWire.Config.socket_options(s.c, :handshake)
        |> Keyword.put(:server_name_indication, host)
        |> Keyword.put(:customize_hostname_check,
          match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
        )
        |> Kernel.++(NodeWire.Config.extra_socket_options(s.c))

      case :ssl.connect(host, Keyword.fetch!(s.c.transport, :port), options, s.c.tls_timeout) do
        {:ok, socket} ->
          NodeWire.Events.emit(:tls_connected, s.conn)
          send(s.manager, {:tls_connected, self()})
          s = %{s | socket: socket}

          case client_handshake(s) do
            {:ok, s} -> {:noreply, s}
            {:error, r, s} -> stop(r, s)
          end

        {:error, reason} ->
          stop(connect_error(reason), s)
      end
    end)
  end

  # A failed hostname check is reported by :ssl as a handshake failure.
  @verification_alerts [
    :bad_certificate,
    :unsupported_certificate,
    :certificate_revoked,
    :certificate_expired,
    :certificate_unknown,
    :unknown_ca,
    :handshake_failure
  ]

  defp connect_error({:tls_alert, {alert, _}}) when alert in @verification_alerts,
    do: :tls_verification_failed

  defp connect_error({:tls_alert, _}), do: :tls_handshake_failed
  defp connect_error(_), do: :connect_failed

  def handle_call({:bootstrap, socket}, {worker, _}, s) do
    Process.link(worker)
    s = %{s | socket: socket}
    NodeWire.Events.emit(:tls_connected, s.conn)

    guarded(s, fn ->
      case server_handshake(s) do
        {:ok, s} ->
          {:reply, :ok, s}

        {:error, r, s} ->
          if r in [
               :authentication_failed,
               :duplicate_identity,
               :incompatible_protocol,
               :missing_capabilities
             ],
             do: :ssl.send(socket, Control.encode(:reject, %{"code" => Atom.to_string(r)}))

          cleanup(r, s)
          {:stop, :normal, {:error, r}, s}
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

  def handle_call({:send, message, opts}, _, s) do
    # Callback exceptions after a write must always be reported as ambiguous.
    result =
      try do
        outgoing(s, message, Keyword.fetch(opts, :on_sent))
      rescue
        _ -> {:fatal, {:outcome_unknown, :callback_failed}, s}
      catch
        _, _ -> {:fatal, {:outcome_unknown, :callback_failed}, s}
      end

    case result do
      {:ok, s} ->
        {:reply, :ok, s}

      {:error, r} ->
        {:reply, {:error, r}, s}

      {:fatal, r, s} ->
        cleanup(send_failure(r, s), s)
        {:stop, :normal, {:error, r}, s}
    end
  end

  def handle_call({:close, id, reason}, _, %{conn: %{id: id}} = s) do
    :ssl.send(s.socket, Control.encode(:close, %{"reason" => safe_close(reason)}))
    cleanup(Control.decode_close_reason(safe_close(reason)), s)
    {:stop, :normal, :ok, s}
  end

  def handle_call(_, _, s), do: {:reply, {:error, :stale_connection}, s}

  def handle_info({:DOWN, _, :process, manager, _}, %{manager: manager} = s),
    do: stop(:transport_closed, s)

  def handle_info({:ssl, socket, frame}, %{socket: socket} = s) do
    guarded(s, fn ->
      case incoming(s, frame) do
        {:ok, s} ->
          :ssl.setopts(socket, active: :once)
          {:noreply, s}

        {:error, r, s} ->
          NodeWire.Events.emit(:frame_rejected, s.conn, NodeWire.Events.reason(r))
          stop(r, s)
      end
    end)
  end

  def handle_info({:ssl_closed, socket}, %{socket: socket} = s), do: stop(:transport_closed, s)
  def handle_info({:ssl_error, socket, _}, %{socket: socket} = s), do: stop(:transport_closed, s)

  def handle_info({:nw_timer, kind, token}, s) do
    if s.timers[kind] && elem(s.timers[kind], 0) == token do
      case kind do
        :readiness ->
          stop(:readiness_timeout, s)

        :receive_heartbeat ->
          stop(:heartbeat_timeout, s)

        :send_heartbeat ->
          case :ssl.send(s.socket, Control.encode(:heartbeat, nil)) do
            :ok -> {:noreply, timer(s, kind, s.c.heartbeat[:send_interval_ms])}
            _ -> stop(:transport_closed, s)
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

  def handle_info(message, s)
      when is_tuple(message) and
             elem(message, 0) in [
               :ssl,
               :ssl_closed,
               :ssl_error,
               :ssl_passive,
               :nodewire_app,
               :nw_timer
             ],
      do: {:noreply, s}

  def handle_info(message, s), do: app_info(message, s)

  defp reserved_message?(message) when is_tuple(message) and tuple_size(message) > 0,
    do:
      elem(message, 0) in [:ssl, :ssl_closed, :ssl_error, :ssl_passive, :nodewire_app, :nw_timer]

  defp reserved_message?(_), do: false

  defp app_info(message, s) do
    guarded(s, fn ->
      case callback(s, :handle_info, [message, s.conn, s.app]) do
        {:ok, s} -> {:noreply, s}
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
    if reserved_message?(message) do
      NodeWire.Admission.release(s.conn.admission, token)
    else
      send(self(), {:nodewire_app, id, token, queued_at, message})
    end

    {:reply, :ok, s}
  end

  defp admitted(request, token, queued_at, from, s) do
    queue_wait(s, queued_at)

    try do
      handle_call(request, from, s)
    after
      NodeWire.Admission.release(s.conn.admission, token)
    end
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

    with {:ok, frame} <- :ssl.recv(s.socket, 0, s.c.handshake_timeout),
         {:ok, :hello, hello} <- Control.decode(frame, s.c.limits[:max_handshake_packet_bytes]),
         {:ok, {m, caps}} <- Negotiation.select(s.c.protocols, hello, s.c.required),
         {:ok, app} <- invoke(s, :init, [s.c.args]) do
      s = %{s | app: app, conn: peer(s.conn, s.socket)}

      case invoke(s, :authenticate, [hello["credentials"], s.conn, app]) do
        {:ok, identity, app} ->
          if Control.identity?(identity) do
            s = selected(%{s | app: app}, m, caps, identity)

            case GenServer.call(s.registry, {:claim, s.conn}) do
              :ok ->
                accept =
                  Map.merge(Negotiation.offer(m), %{
                    "protocol" => m.protocol_id(),
                    "identity" => identity,
                    "capabilities" => caps
                  })

                case :ssl.send(s.socket, Control.encode(:accept, accept)) do
                  :ok -> negotiated(s)
                  _ -> {:error, :transport_closed, s}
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

  defp client_handshake(s) do
    NodeWire.Events.emit(:handshake_started, s.conn)
    s = %{s | conn: peer(s.conn, s.socket)}

    with {:ok, app} <- invoke(s, :init, [s.c.args]),
         {:ok, credentials, app} <- invoke(%{s | app: app}, :handshake_data, [s.conn, app]) do
      hello = Negotiation.hello(s.c.protocols, s.c.required, credentials)
      s = %{s | app: app}

      with true <- Control.valid?(:hello, hello),
           frame = Control.encode(:hello, hello),
           true <- byte_size(frame) <= s.c.limits[:max_handshake_packet_bytes],
           :ok <- :ssl.send(s.socket, frame),
           {:ok, frame} <- :ssl.recv(s.socket, 0, s.c.handshake_timeout) do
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
        {:error, :timeout} -> {:error, :handshake_timeout, s}
        {:error, :closed} -> {:error, :transport_closed, s}
        _ -> {:error, :invalid_handshake, s}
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

  defp peer(conn, socket) do
    case :ssl.peername(socket) do
      {:ok, {address, port}} -> %{conn | peer: %{address: address, port: port}}
      _ -> conn
    end
  end

  defp selected(s, m, caps, identity),
    do: %{
      s
      | conn: %{
          s.conn
          | identity: identity,
            protocol: m,
            protocol_version: m.version(),
            capabilities: caps,
            phase: s.c.initial
        }
    }

  defp negotiated(s) do
    NodeWire.Events.emit(:handshake_accepted, s.conn)
    :ok = :ssl.setopts(s.socket, packet_size: s.c.limits[:max_packet_bytes])
    s = %{s | negotiated: true}
    s = if s.conn.phase == s.c.ready, do: s, else: timer(s, :readiness, s.c.readiness_timeout)

    s =
      timer(s, :send_heartbeat, s.c.heartbeat[:send_interval_ms])
      |> timer(:receive_heartbeat, s.c.heartbeat[:receive_timeout_ms])

    publish(s, :connected)
    if s.conn.phase == s.c.ready, do: publish(s, :ready)

    case callback(s, :handle_negotiated, [s.conn, s.app]) do
      {:ok, s} ->
        :ssl.setopts(s.socket, active: :once)
        {:ok, s}

      error ->
        error
    end
  end

  defp publish(s, event) do
    NodeWire.Events.emit(event, s.conn)
    if event == :ready, do: NodeWire.Events.emit(:application_ready, s.conn)
    if s.registry, do: GenServer.call(s.registry, {:publish, s.conn, event})
    if s.manager, do: send(s.manager, {:session, self(), s.conn})
    :ok
  end

  defp incoming(s, frame) do
    case Wire.decode(frame, s.c.limits[:max_packet_bytes]) do
      {:ok, 1, _, _} ->
        case Control.decode(frame, s.c.limits[:max_control_packet_bytes]) do
          {:ok, :heartbeat, nil} ->
            {:ok, timer(s, :receive_heartbeat, s.c.heartbeat[:receive_timeout_ms])}

          {:ok, :close, %{"reason" => reason}} ->
            {:error, Control.decode_close_reason(reason), s}

          _ ->
            {:error, :malformed_control, s}
        end

      {:ok, 2, id, data} ->
        case Enum.find(s.conn.protocol.message_types(), fn {_, code} -> code == id end) do
          {name, ^id} ->
            NodeWire.Events.emit(:message_received, s.conn, nil, %{bytes: byte_size(frame)}, %{
              message_type: name
            })

            if name in s.c.phases[s.conn.phase].incoming,
              do: decode_message(s, name, data),
              else: failure(s, :phase, :message_not_allowed)

          nil ->
            failure(s, :phase, :unknown_message)
        end

      _ ->
        {:error, :invalid_frame, s}
    end
  end

  defp decode_message(s, name, data) do
    case NodeWire.Codec.decode(s.conn.protocol.codec(), data) do
      {:ok, payload} ->
        result =
          invoke(s, :validate_message, [name, payload, s.conn, s.app], %{message_type: name})

        case result do
          {:ok, validated} -> callback(s, :handle_message, [{name, validated}, s.conn, s.app])
          {:error, reason} -> failure(s, :validation, reason)
          _ -> failure(s, :validation, :invalid_callback_return)
        end

      {:error, reason} ->
        failure(s, :decode, reason)
    end
  end

  defp failure(s, stage, reason) do
    code = if is_atom(reason), do: reason, else: :application_rejected
    error = %NodeWire.Error{stage: stage, code: code, connection_id: s.conn.id}
    {:error, error, s}
  end

  defp outgoing(s, {name, payload}, tag) do
    policy = s.c.phases[s.conn.phase]

    cond do
      not Map.has_key?(s.conn.protocol.message_types(), name) ->
        {:error, {:invalid_outbound, :unknown_message}}

      name not in policy.outgoing ->
        r =
          if s.conn.phase != s.c.ready and name in s.c.phases[s.c.ready].outgoing,
            do: :not_ready,
            else: {:message_not_allowed, s.conn.phase}

        {:error, r}

      true ->
        with {:ok, payload} <- validate_outbound(s, name, payload),
             {:ok, frame} <- encode_outbound(s, name, payload),
             :ok <- check_frame_size(s, frame) do
          NodeWire.Events.emit(:send_attempted, s.conn)

          write =
            NodeWire.Events.timed(
              :socket_write,
              s.conn,
              %{message_type: name, bytes: byte_size(frame)},
              fn ->
                :ssl.send(s.socket, frame)
              end
            )

          case write do
            :ok ->
              NodeWire.Events.emit(:send_accepted, s.conn, nil, %{bytes: byte_size(frame)}, %{
                message_type: name
              })

              commit_sent(s, tag)

            _ ->
              NodeWire.Events.emit(:send_ambiguous, s.conn, :write_failed)
              {:fatal, {:outcome_unknown, :write_failed}, s}
          end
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

  defp outgoing(_, _, _), do: {:error, {:invalid_outbound, :invalid_message}}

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
        {:fatal, {:outcome_unknown, :post_send_failed}, s}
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
        [{name, _}, _, _] when f == :handle_message -> %{message_type: name}
        _ -> %{}
      end

    case invoke(s, f, args, metadata) do
      {:noreply, app} ->
        {:ok, %{s | app: app}}

      {:noreply, app, actions} when is_list(actions) ->
        if valid_actions?(actions, s),
          do: actions(%{s | app: app}, actions),
          else: {:error, :invalid_actions, s}

      {:stop, reason, app} ->
        policy = Keyword.get(s.c.opts, :reconnect_policy, %{})

        reason =
          if is_atom(reason) and Map.has_key?(policy, reason),
            do: reason,
            else: :application_rejected

        {:error, reason, %{s | app: app}}

      _ ->
        {:error, :invalid_callback, s}
    end
  end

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
              Map.has_key?(s.conn.protocol.message_types(), n) and n in s.c.phases[phase].outgoing

            {:send, {n, _}, [tag: _]} ->
              Map.has_key?(s.conn.protocol.message_types(), n) and n in s.c.phases[phase].outgoing

            {:phase, p} ->
              p in s.c.phases[phase].next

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

  defp actions(s, []), do: {:ok, s}

  defp actions(s, [a | rest]) do
    result =
      case a do
        {:send, message} ->
          outgoing(s, message, :error)

        {:send, message, [tag: tag]} ->
          outgoing(s, message, {:ok, tag})

        {:phase, next} ->
          phase(s, next)

        {:close, reason} ->
          :ssl.send(s.socket, Control.encode(:close, %{"reason" => safe_close(reason)}))
          {:error, Control.decode_close_reason(safe_close(reason)), s}
      end

    case result do
      {:ok, s} -> actions(s, rest)
      {:error, r} -> {:error, send_failure(r, s), s}
      {:fatal, r, s} -> {:error, send_failure(r, s), s}
      other -> other
    end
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
      conn = %{s.conn | phase: next}

      case invoke(s, :handle_phase_change, [s.conn.phase, next, conn, s.app]) do
        {:noreply, app} ->
          # publish/2 emits :phase_changed itself unless it announces :ready instead.
          if next == s.c.ready, do: NodeWire.Events.emit(:phase_changed, conn)
          s = %{s | conn: conn, app: app}
          s = if next == s.c.ready, do: cancel(s, :readiness), else: s
          publish(s, if(next == s.c.ready, do: :ready, else: :phase_changed))
          {:ok, s}

        _ ->
          {:error, :phase_callback_failed, s}
      end
    else
      {:error, :invalid_phase_transition, s}
    end
  end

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
    try do
      fun.()
    rescue
      error in NodeWire.Error -> stop(error, s)
      _ -> stop(:callback_failed, s)
    catch
      _, _ -> stop(:callback_failed, s)
    end
  end

  defp stop(r, s) do
    cleanup(r, s)
    {:stop, :normal, s}
  end

  defp cleanup(r, s) do
    if not s.negotiated,
      do: NodeWire.Events.emit(:handshake_rejected, s.conn, NodeWire.Events.reason(r))

    release_identity(s, r)
    if r in [:heartbeat_timeout, :readiness_timeout], do: NodeWire.Events.emit(r, s.conn)
    NodeWire.Events.emit(:connection_closed, s.conn, NodeWire.Events.reason(r))
    if s.manager, do: send(s.manager, {:failed, self(), r})
    if s.socket, do: :ssl.close(s.socket)

    try do
      if s.app, do: invoke(s, :handle_disconnect, [r, s.conn, s.app])
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end
  end

  defp release_identity(%{registry: nil}, _reason), do: :ok

  defp release_identity(s, reason) do
    GenServer.call(s.registry, {:release, s.conn, NodeWire.Events.reason(reason)})
  catch
    :exit, _ -> :ok
  end

  def terminate(_, s) do
    if s.socket, do: :ssl.close(s.socket)
    if s.conn.admission, do: GenServer.stop(s.conn.admission, :normal)
  catch
    :exit, _ -> :ok
  end
end
