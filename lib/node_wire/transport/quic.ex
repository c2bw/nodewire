if Code.ensure_loaded?(Quicx) do
  defmodule NodeWire.Transport.QUIC do
    @moduledoc false
    @behaviour NodeWire.Transport
    alias NodeWire.Transport.QUIC.{Inbound, Options, Outbound, Record}

    @verification_alerts [
      :bad_certificate,
      :unsupported_certificate,
      :certificate_revoked,
      :certificate_expired,
      :certificate_unknown,
      :unknown_ca,
      :handshake_failure
    ]

    # Failures of accept/1 that aren't the peer's. The listener is still usable, so existing
    # connections must survive.
    @local_errors [:busy, :internal, :invalid_handle, :invalid_options, :not_owner]

    # A closed listener's port stays bound until its connections have drained, which takes a
    # few round trips. While quicx itself restarts, it reports :closed. A supervisor restarting
    # a server would otherwise give up.
    @listen_wait_ms 2_000
    @listen_retry_ms 20
    @accept_wait_ms 5_000
    @control_priority 2
    # Other lanes have quicx's default, 0.
    @default_lane_priority 1

    @piece_bytes 262_144
    # How often a write reports its progress within send_timeout
    @write_slices 10
    # A peer that accepts less than this within send_timeout is treated like one that accepts
    # nothing. TLS is stricter for large messages: the whole message must be sent in that time.
    @progress_bytes 16_384
    # How often a connection is checked for a loss that quicx didn't report
    @check_ms 1_000
    @idle_lane_ms 1_000
    @open_retry_ms 10

    # Buffers, messages and keys must not reach logs.
    @derive {Inspect, only: [:quic, :role, :control, :peer_lanes]}
    defstruct [
      :quic,
      # The rest is unset while the connection is pending.
      :role,
      :limits,
      :send_timeout,
      # The control stream, opened or accepted when first used
      :control,
      # From the peer's preface
      :peer_lanes,
      # :unsent | :sent | :broken. A partly written one can't be repeated or followed.
      preface: :unsent,
      # Received on the control stream but not yet returned
      buffer: "",
      # Set by activate/1.
      outbound: nil,
      inbound: nil,
      # quicx resets a stream once its handle is unused, so these keep the ones in use:
      # our lanes by target until their DONE, and the peer's by stream id until their end.
      lanes: %{},
      streams: %{},
      # Lanes that no stream could be opened for yet, with their other commands in order
      unopened: %{},
      # nil | :closed | :failed. Once the peer or a timeout has closed the connection, quicx
      # still returns what has arrived. After another failure, lanes may never end or reads be
      # answered, so nothing more is waited for.
      lost: nil,
      # Whether anything arrived or was delivered since the last check
      active: false,
      # Refs of messages that couldn't be written since
      unsent: [],
      # Stream ids with a read under way, and whether we may still be given streams
      reads: MapSet.new(),
      accepting: false,
      # Reply reference of each write => see write/3
      writes: %{},
      # Bytes that quicx has accepted on all lanes since they last counted as progress, and how
      # often they have
      accepted: 0,
      advances: 0,
      # When that last happened, or a DONE arrived
      progressed: 0,
      # The latest frame from the control stream that the session doesn't have yet. These are
      # heartbeats, so one stands for any before it.
      heartbeat: nil,
      # Whether the session wants another frame
      demand: false,
      # Whether a :wake message is on its way
      woken: false,
      # Newest first, not yet returned to the session
      events: []
    ]

    @impl true
    def multi_lane?, do: true

    @impl true
    def needs_finish?, do: true

    @impl true
    defdelegate validate!(opts, c), to: Options

    @impl true
    def listen(c), do: listen(c, deadline(@listen_wait_ms))

    defp listen(c, deadline) do
      case Quicx.listen(Keyword.fetch!(c.transport, :port), c.transport_opts) do
        {:ok, listener} ->
          {:ok, listener}

        {:error, reason} when reason in [:bind, :closed] ->
          if remaining(deadline) > 0 do
            Process.sleep(@listen_retry_ms)
            listen(c, deadline)
          else
            {:error, reason}
          end

        {:error, reason} when is_atom(reason) ->
          {:error, reason}

        _ ->
          {:error, :tls_configuration_failed}
      end
    end

    @impl true
    def port(listener) do
      {:ok, {_, port}} = Quicx.sockname(listener)
      port
    end

    @impl true
    def close_listener(listener) do
      Quicx.close(listener)
      :ok
    end

    @impl true
    def reload_certs(listener, c) do
      certs = Keyword.take(c.transport_opts, [:certfile, :keyfile, :cert, :key, :sni_certs])
      Quicx.reload_certs(listener, certs)
    end

    @impl true
    def accept(listener) do
      case Quicx.accept(listener, @accept_wait_ms) do
        {:ok, quic} -> {:ok, %__MODULE__{quic: quic}}
        {:error, :timeout} -> accept(listener)
        {:error, :closed} -> {:error, :closed}
        {:error, reason} when reason in @local_errors -> {:retry, reason}
        {:error, _} -> {:refused, :tls_handshake_failed}
      end
    end

    # quicx hands out connections once their handshake is complete.
    @impl true
    def handshake(pending, c), do: {:ok, conn(pending.quic, c)}

    @impl true
    def discard(pending), do: close(pending, nil, 0)

    @impl true
    def connect(c) do
      host = Keyword.fetch!(c.transport, :host)
      host = if is_tuple(host), do: host, else: to_string(host)

      # The client kills the session after tls_timeout, so give the reason just before that.
      timeout = c.tls_timeout - min(div(c.tls_timeout, 10), 100)
      opts = Keyword.put(c.transport_opts, :timeout, timeout)

      case Quicx.connect(host, Keyword.fetch!(c.transport, :port), opts) do
        {:ok, quic} -> {:ok, conn(quic, c)}
        {:error, {:tls, detail}} -> {:error, tls_error(detail)}
        {:error, _} -> {:error, :connect_failed}
      end
    end

    defp conn(quic, c),
      do: %__MODULE__{
        quic: quic,
        role: c.role,
        limits: c.limits,
        send_timeout: c.send_timeout
      }

    @impl true
    def controlling_process(conn, pid), do: Quicx.controlling_process(conn.quic, pid)

    @impl true
    def peername(conn), do: Quicx.peername(conn.quic)

    @impl true
    def recv_control(conn, timeout) do
      deadline = deadline(timeout)
      with {:ok, conn} <- open_control(conn, deadline), do: read_frame(conn, deadline)
    end

    @impl true
    def send_control(conn, frame) do
      deadline = deadline(conn.send_timeout)

      with {:ok, conn} <- open_control(conn, deadline) do
        with false <- early_lane?(conn),
             :ok <- Quicx.send(conn.control, Record.encode(:frame, frame), remaining(deadline)) do
          {:ok, conn}
        else
          true -> {:error, :invalid_handshake, conn}
          # There may be messages left to deliver first.
          {:error, _} when conn.outbound != nil -> {:ok, conn |> lost() |> wake()}
          {:error, reason} -> {:error, error(reason), conn}
        end
      end
    end

    # Streams don't follow the connection to a new owner, so this waits for the first use.
    # The stream is kept even if a later step fails, as there can't be a second one.
    defp open_control(%{control: nil} = conn, deadline) do
      case control_stream(conn, deadline) do
        {:ok, stream} -> open_control(%{conn | control: stream}, deadline)
        {:error, reason} -> {:error, error(reason), conn}
      end
    end

    defp open_control(%{preface: :unsent} = conn, deadline) do
      preface = Record.encode(:preface, conn.limits[:max_lanes])

      with :ok <- Quicx.set_priority(conn.control, @control_priority),
           :ok <- Quicx.send(conn.control, preface, remaining(deadline)) do
        {:ok, %{conn | preface: :sent}}
      else
        {:error, {:partial, _, reason}} -> {:error, error(reason), %{conn | preface: :broken}}
        {:error, reason} -> {:error, error(reason), conn}
      end
    end

    defp open_control(%{preface: :broken} = conn, _), do: {:error, :closed, conn}
    defp open_control(conn, _), do: {:ok, conn}

    defp control_stream(%{role: :client} = conn, deadline),
      do: Quicx.open_stream(conn.quic, :bidi, remaining(deadline))

    defp control_stream(%{role: :server} = conn, deadline) do
      case Quicx.accept_stream(conn.quic, remaining(deadline)) do
        {:ok, %{direction: :bidi} = stream} ->
          with :ok <- Quicx.setopts(conn.quic, active_streams: :once), do: {:ok, stream}

        {:ok, _lane} ->
          {:error, :invalid_handshake}

        error ->
          error
      end
    end

    # Honest clients open lanes only after ACCEPT. Unread ones would let a client that never
    # authenticates fill the receive window. On clients, lanes may overtake ACCEPT, and wait
    # in quicx until activate/1.
    defp early_lane?(%{role: :server, outbound: nil, quic: quic}) do
      receive do
        {:quicx, ^quic, {:stream, _}} -> true
      after
        0 -> false
      end
    end

    defp early_lane?(_), do: false

    defp read_frame(conn, deadline) do
      # The preface comes first, and only once.
      expected = if conn.peer_lanes, do: [:frame], else: [:preface]

      case next_record(conn, expected, conn.limits[:max_handshake_packet_bytes]) do
        {:ok, :preface, peer_lanes, conn} ->
          read_frame(%{conn | peer_lanes: peer_lanes}, deadline)

        {:ok, :frame, frame, conn} ->
          {:ok, frame, conn}

        :more ->
          case receive_control(conn, deadline) do
            {:ok, data} -> read_frame(%{conn | buffer: conn.buffer <> data}, deadline)
            :eof -> {:error, :closed, conn}
            {:error, reason} -> {:error, error(reason), conn}
          end

        {:error, _} ->
          {:error, :invalid_handshake, conn}
      end
    end

    defp receive_control(%{role: :client} = conn, deadline),
      do: Quicx.recv(conn.control, 0, remaining(deadline))

    # Also notices lanes, so it can't use recv/3.
    defp receive_control(conn, deadline) do
      with :ok <- Quicx.setopts(conn.control, active: :once) do
        with nil <- control_message(conn, remaining(deadline)),
             _ = Quicx.setopts(conn.control, active: false),
             # Data may have arrived just before that.
             nil <- control_message(conn, 0),
             do: {:error, :timeout}
      end
    end

    defp control_message(%{quic: quic, control: control}, timeout) do
      receive do
        {:quicx, ^quic, {:stream, _}} -> {:error, :invalid_handshake}
        {:quicx, ^control, {:data, data}} -> {:ok, data}
        {:quicx, ^control, :finished} -> :eof
        {:quicx, ^control, {:error, reason}} -> {:error, reason}
        {:quicx, ^control, {:reset, _} = reason} -> {:error, reason}
      after
        timeout -> nil
      end
    end

    # Takes a record off the control stream's buffer.
    defp next_record(conn, expected, max_bytes) do
      with {:ok, type, length, rest} <- Record.header(conn.buffer) do
        cond do
          type not in expected or length > max_bytes ->
            {:error, :invalid_frame}

          byte_size(rest) < length ->
            :more

          true ->
            {body, rest} = :erlang.split_binary(rest, length)

            with {:ok, value} <- Record.body(type, body),
                 do: {:ok, type, value, %{conn | buffer: rest}}
        end
      end
    end

    defp deadline(:infinity), do: :infinity
    defp deadline(timeout), do: System.monotonic_time(:millisecond) + timeout

    defp remaining(:infinity), do: :infinity
    defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

    defp error({:partial, _, reason}), do: error(reason)
    defp error(:transport), do: :closed
    defp error(reason) when is_atom(reason), do: reason
    # The peer closed the connection, or reset or stopped the stream.
    defp error({_, _}), do: :closed

    defp tls_error(alert) when alert in @verification_alerts, do: :tls_verification_failed
    defp tls_error(_), do: :tls_handshake_failed

    @impl true
    def activate(conn) do
      # The server has accepted streams since the handshake began.
      accept = if conn.role == :client, do: [active_streams: :once], else: []

      %{
        conn
        | accepting: true,
          # Our send window has room for this many of our own unread lanes, and then for the
          # control stream. A peer with a larger :stream_window can still fill it.
          outbound: Outbound.new(min(conn.peer_lanes, conn.limits[:max_lanes])),
          inbound:
            Inbound.new(
              conn.limits[:max_lanes],
              conn.limits[:max_receive_bytes],
              conn.limits[:max_packet_bytes]
            )
      }
      |> schedule_check()
      |> open(:default)
      |> check(Quicx.setopts(conn.quic, accept ++ [notify_close: true]))
      |> control()
      |> wake()
    end

    # Frames are returned one at a time through the mailbox, so that heartbeats and other
    # messages get a turn between them.
    @impl true
    def next(conn), do: wake(%{conn | demand: true})

    @impl true
    def send_message(conn, lane, ref, frame),
      do: {:pending, conn |> sending(Outbound.send(conn.outbound, lane, ref, frame)) |> wake()}

    @impl true
    def ordering_point(conn, point),
      do: conn |> sending(Outbound.ordering_point(conn.outbound, point)) |> wake()

    @impl true
    def allow_lanes(conn), do: conn |> receiving(Inbound.allow(conn.inbound)) |> wake()

    @impl true
    def handle_message(message, conn) do
      case handle(message, conn) do
        :unknown -> :unknown
        conn -> conn |> deliver_heartbeat() |> deliver() |> report_loss() |> take_events()
      end
    end

    defp handle({:nodewire_quic, quic, message}, %{quic: quic} = conn) do
      case message do
        :wake -> %{conn | woken: false}
        :check -> check_loss(conn)
        :open -> retry_open(conn)
        {:idle, number, token} -> sending(conn, Outbound.idle(conn.outbound, number, token))
      end
    end

    defp handle({:quicx_reply, reply, result}, conn) do
      case Map.pop(conn.writes, reply) do
        {nil, _} -> :unknown
        {write, writes} -> written(%{conn | writes: writes}, write, result)
      end
    end

    defp handle({:quicx, quic, event}, %{quic: quic} = conn) do
      case event do
        {:stream, %{direction: :uni} = stream} ->
          %{conn | streams: Map.put(conn.streams, stream.id, stream), active: true}
          |> check(Quicx.setopts(quic, active_streams: :once))
          |> receiving(Inbound.opened(conn.inbound, stream.id))

        :streams_passive ->
          conn

        # The control stream is the only bidirectional one.
        {:stream, _} ->
          closed(conn, :invalid_frame)

        {:closed, _} ->
          lost(conn)

        # No more streams. The connection can go on without them.
        {:error, _} ->
          conn = %{conn | accepting: false}
          if gone?(conn), do: lost(conn), else: conn
      end
    end

    defp handle({:quicx, control, event}, %{control: control} = conn) do
      case event do
        {:data, data} -> control(%{conn | buffer: conn.buffer <> data})
        :passive -> conn
        _ -> lost(conn)
      end
    end

    defp handle({:quicx, %{id: id} = stream, event}, conn) do
      case conn.streams do
        %{^id => ^stream} -> lane(conn, id, event)
        # Often a last :passive.
        _ -> :unknown
      end
    end

    defp handle(_, _), do: :unknown

    defp lane(conn, _, :passive), do: conn

    defp lane(conn, id, event) do
      conn = %{conn | reads: MapSet.delete(conn.reads, id), active: true}

      case event do
        {:data, data} ->
          receiving(conn, Inbound.data(conn.inbound, id, data))

        :finished ->
          %{conn | streams: Map.delete(conn.streams, id)}
          |> receiving(Inbound.finished(conn.inbound, id))

        # Reset, or lost with the connection
        _ ->
          lost(conn)
      end
    end

    defp control(conn) do
      case next_record(conn, [:frame, :done], conn.limits[:max_control_packet_bytes]) do
        {:ok, :frame, frame, conn} ->
          control(%{conn | heartbeat: frame})

        {:ok, :done, number, conn} ->
          case Outbound.done(conn.outbound, number) do
            {:ok, commands, outbound} ->
              %{conn | lanes: Map.delete(conn.lanes, number)}
              |> progressed()
              |> sending({commands, outbound})
              |> control()

            {:error, _} ->
              closed(conn, :invalid_frame)
          end

        :more ->
          check(conn, Quicx.setopts(conn.control, active: :once))

        {:error, _} ->
          closed(conn, :invalid_frame)
      end
    end

    defp receiving(conn, {:ok, commands, inbound}), do: receiving(conn, {commands, inbound})
    defp receiving(conn, {:error, reason}), do: closed(conn, reason)

    defp receiving(conn, {commands, inbound}) do
      Enum.reduce(commands, %{conn | inbound: inbound}, fn
        {:read, id}, conn ->
          case Quicx.setopts(conn.streams[id], active: :once) do
            :ok -> %{conn | reads: MapSet.put(conn.reads, id)}
            {:error, _} -> lost(conn)
          end

        {:done, _}, %{lost: lost} = conn when lost != nil ->
          conn

        {:done, number}, conn ->
          check(conn, Quicx.send(conn.control, Record.encode(:done, number), conn.send_timeout))
      end)
    end

    defp sending(conn, {commands, outbound}),
      do: Enum.reduce(commands, %{conn | outbound: outbound}, &run/2)

    # Nothing can be written any more.
    defp run({:write, _, ref, _}, %{lost: lost} = conn) when lost != nil, do: unsent(conn, ref)
    defp run(_, %{lost: lost} = conn) when lost != nil, do: conn

    defp run({:open, number}, conn), do: open(conn, number)

    defp run({:idle_timer, number, token}, conn) do
      Process.send_after(self(), message(conn, {:idle, number, token}), @idle_lane_ms)
      conn
    end

    defp run(command, conn) do
      target = elem(command, 1)

      case conn do
        %{unopened: %{^target => commands}} ->
          put_in(conn.unopened[target], commands ++ [command])

        %{lanes: %{^target => stream}} ->
          case command do
            {:write, _, ref, data} ->
              write(conn, stream, %{target: target, ref: ref, data: IO.iodata_to_binary(data)})

            {:finish, _} ->
              check(conn, Quicx.finish(stream))
          end

        # It couldn't be opened, so the connection is closing.
        _ ->
          conn
      end
    end

    # Credit for a finished lane can return after its DONE. Opening then waits its turn.
    defp open(conn, target) when conn.unopened != %{},
      do: put_in(conn.unopened[target], [])

    defp open(conn, target) do
      case Quicx.open_stream(conn.quic, :uni, 0) do
        {:ok, stream} ->
          conn = put_in(conn.lanes[target], stream)

          if target == :default,
            do: check(conn, Quicx.set_priority(stream, @default_lane_priority)),
            else: conn

        {:error, :timeout} ->
          Process.send_after(self(), message(conn, :open), @open_retry_ms)
          put_in(conn.unopened[target], [])

        {:error, _} ->
          lost(conn)
      end
    end

    # Stops at the first lane that still can't be opened, as each attempt takes a while.
    defp retry_open(%{lost: lost} = conn) when lost != nil, do: conn

    defp retry_open(conn) do
      unopened = conn.unopened
      target = unopened |> Map.keys() |> Enum.min()
      {commands, rest} = Map.pop!(unopened, target)
      conn = open(%{conn | unopened: %{}}, target)

      cond do
        conn.unopened != %{} -> %{conn | unopened: unopened}
        rest == %{} -> Enum.reduce(commands, conn, &run/2)
        true -> retry_open(Enum.reduce(commands, %{conn | unopened: rest}, &run/2))
      end
    end

    # Hands over the next piece. The time limit is for all lanes together, as a slow link or
    # another lane can hold this one up for long. So quicx gets a short limit, after which
    # written/3 decides whether to go on.
    defp write(conn, stream, %{data: data} = write, idle \\ 0) do
      size = min(byte_size(data), @piece_bytes)

      case Quicx.send_async(stream, binary_part(data, 0, size), timeout: slice(conn)) do
        {:ok, reply} ->
          # `idle` counts the attempts in a row without progress on any lane.
          write = Map.merge(write, %{size: size, idle: idle, advances: conn.advances})
          put_in(conn.writes[reply], write)

        {:error, _} ->
          conn |> unsent(write.ref) |> lost()
      end
    end

    defp slice(conn), do: max(div(conn.send_timeout, @write_slices), 1)

    defp written(conn, %{target: target, ref: ref, data: data} = write, result) do
      accepted =
        case result do
          :ok -> write.size
          {:error, {:partial, bytes, _}} -> bytes
          {:error, _} -> 0
        end

      conn = accepted(conn, accepted, result == :ok)
      write = %{write | data: binary_part(data, accepted, byte_size(data) - accepted)}
      idle = if conn.advances == write.advances, do: write.idle + 1, else: 0

      cond do
        write.data == "" ->
          conn = if ref, do: event(conn, {:sent, ref}), else: conn
          sending(conn, Outbound.written(conn.outbound, target))

        conn.lost || gone?(conn) ||
            (result not in [:ok, {:error, :timeout}] and
               not match?({:error, {:partial, _, :timeout}}, result)) ->
          conn |> unsent(ref) |> lost()

        # One more than the limit, because other lanes report what they got accepted at the
        # end of an attempt.
        idle > @write_slices ->
          if ref, do: event(conn, {:send_failed, ref}), else: closed(conn)

        true ->
          write(conn, conn.lanes[target], write, idle)
      end
    end

    # Finishing a piece is progress too, however small it was.
    defp accepted(conn, bytes, finished) do
      conn = %{conn | accepted: conn.accepted + bytes}

      if finished or conn.accepted >= @progress_bytes,
        do: progressed(%{conn | accepted: 0, advances: conn.advances + 1}),
        else: conn
    end

    defp unsent(conn, nil), do: conn
    defp unsent(conn, ref), do: %{conn | unsent: [ref | conn.unsent]}

    defp gone?(conn), do: Quicx.close_reason(conn.quic) != {:ok, nil}

    # The session is told once it has every message that can still be delivered.
    defp lost(conn) do
      # A local close, such as when quicx stops, cancels reads without a message.
      lost =
        case Quicx.close_reason(conn.quic) do
          {:ok, reason} when reason not in [nil, :closed] -> :closed
          _ -> :failed
        end

      # Failing heartbeats come here again and again.
      %{conn | lost: lost, active: conn.active or conn.lost == nil}
    end

    # quicx reports no loss if it is stopped, and then no longer answers reads. What had
    # arrived is there at once, so after a loss, a whole interval without any is the end.
    defp check_loss(conn) do
      conn =
        cond do
          conn.lost == nil -> if gone?(conn), do: lost(conn), else: conn
          conn.demand and not conn.active -> %{conn | lost: :failed}
          true -> conn
        end

      schedule_check(%{conn | active: false})
    end

    defp schedule_check(conn) do
      Process.send_after(self(), message(conn, :check), @check_ms)
      conn
    end

    defp report_loss(%{lost: nil} = conn), do: conn

    # A frame that was asked for and not found
    defp report_loss(%{demand: true} = conn) do
      if conn.lost == :failed or (not conn.accepting and Enum.empty?(conn.reads)),
        do: give_up(%{conn | demand: false}),
        else: conn
    end

    defp report_loss(conn), do: conn

    defp give_up(conn) do
      conn.unsent
      |> Enum.reverse()
      |> Enum.reduce(%{conn | unsent: []}, &event(&2, {:send_failed, &1}))
      |> closed()
    end

    # Heartbeats don't wait to be asked for.
    defp deliver_heartbeat(%{heartbeat: nil} = conn), do: conn

    defp deliver_heartbeat(%{heartbeat: frame} = conn),
      do: event(%{conn | heartbeat: nil}, {:frame, frame})

    defp deliver(%{demand: true} = conn) do
      case Inbound.pop(conn.inbound) do
        {:frame, frame, commands, inbound} ->
          %{conn | demand: false, active: true}
          |> event({:frame, frame})
          |> receiving({commands, inbound})

        {:empty, inbound} ->
          %{conn | inbound: inbound}
      end
    end

    defp deliver(conn), do: conn

    defp check(conn, :ok), do: conn
    defp check(conn, {:error, _}), do: lost(conn)

    defp closed(conn, reason \\ :transport_closed), do: event(conn, {:closed, reason})
    defp event(conn, event), do: %{conn | events: [event | conn.events]}
    defp take_events(conn), do: {Enum.reverse(conn.events), %{conn | events: []}}
    defp progressed(conn), do: %{conn | progressed: System.monotonic_time(:millisecond)}
    defp message(conn, message), do: {:nodewire_quic, conn.quic, message}

    # For callbacks that can't return events themselves.
    defp wake(%{woken: false} = conn)
         when conn.demand or conn.events != [] or conn.heartbeat != nil do
      send(self(), message(conn, :wake))
      %{conn | woken: true}
    end

    defp wake(conn), do: conn

    @impl true
    def own_message?({tag, _, _}) when tag in [:quicx, :quicx_reply, :nodewire_quic], do: true
    def own_message?(_), do: false

    # A send may be waiting for a DONE or a stream rather than a write, so the control stream
    # and timers are handled too. Heartbeats are not progress, or they could make this last
    # forever. It returns only after progress or a failure, so calling it again can't either.
    @impl true
    def await(conn), do: await_settled(progressed(conn))

    defp await_settled(conn) do
      if Enum.any?(conn.events, &(not match?({:frame, _}, &1))) do
        {events, conn} = take_events(conn)
        {events, wake(conn)}
      else
        # As in written/3, progress may be reported one attempt late.
        deadline = conn.progressed + conn.send_timeout + slice(conn)
        message = if conn.lost, do: nil, else: receive_own(conn, remaining(deadline))

        if message,
          do: message |> handle(conn) |> deliver_one() |> await_settled(),
          # The handler holds up whatever else could be delivered.
          else: conn |> give_up() |> take_events()
      end
    end

    # The session keeps frames while it waits, so it gets no more than it asked for.
    defp deliver_one(%{demand: true, heartbeat: frame} = conn) when frame != nil,
      do: deliver_heartbeat(%{conn | demand: false})

    defp deliver_one(conn), do: deliver(conn)

    # All but the lanes' messages. The time limit holds even if more are always queued.
    defp receive_own(_, 0), do: nil

    defp receive_own(%{quic: quic, control: control, writes: writes}, timeout) do
      receive do
        {:quicx_reply, reply, _} = message when is_map_key(writes, reply) -> message
        {:quicx, ^control, _} = message -> message
        {:quicx, ^quic, {:closed, _}} = message -> message
        {:nodewire_quic, ^quic, _} = message -> message
      after
        timeout -> nil
      end
    end

    @impl true
    def close(conn, nil, _) do
      Quicx.close(conn.quic)
      :ok
    end

    # quicx discards undelivered data when closing, so the peer closes first if it can.
    def close(conn, frame, timeout) do
      deadline = deadline(timeout)

      cond do
        frame == :finish -> finish(conn, deadline)
        conn.outbound -> goodbye(conn, frame, deadline)
        true -> reject(conn, frame, deadline)
      end

      close(conn, nil, 0)
    end

    # Without a CLOSE the peer doesn't close, so this waits until it has received everything.
    defp finish(%{outbound: nil}, _), do: :ok

    defp finish(conn, deadline) do
      written? = &Outbound.closed?(&1.outbound)

      conn =
        %{conn | demand: false}
        |> sending(Outbound.close(conn.outbound, nil))
        |> await_peer(deadline, written?)

      if conn.lost == nil and written?.(conn),
        do: Quicx.drain(conn.quic, remaining(deadline))
    end

    defp reject(conn, frame, deadline) do
      with {:ok, conn} <- open_control(conn, deadline),
           data = Record.encode(:frame, frame),
           :ok <- Quicx.send(conn.control, data, timeout: remaining(deadline), fin: true),
           do: Quicx.wait_closed(conn.quic, remaining(deadline))
    end

    defp goodbye(conn, frame, deadline) do
      %{conn | demand: false}
      |> sending(Outbound.close(conn.outbound, frame))
      |> await_peer(deadline)
    end

    defp await_peer(conn, deadline, done? \\ fn _ -> false end) do
      {events, conn} = take_events(conn)

      failed =
        conn.lost != nil or Enum.any?(events, fn {type, _} -> type in [:closed, :send_failed] end)

      message = if failed or done?.(conn), do: nil, else: receive_own(conn, remaining(deadline))
      if message, do: message |> handle(conn) |> await_peer(deadline, done?), else: conn
    end
  end
end
