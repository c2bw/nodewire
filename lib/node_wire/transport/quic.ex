if Code.ensure_loaded?(Quicx) do
  defmodule NodeWire.Transport.QUIC do
    @moduledoc false
    @behaviour NodeWire.Transport
    alias NodeWire.Transport.QUIC.{Options, Record}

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

    @accept_wait_ms 5_000
    @control_priority 2

    # The buffer may hold credentials.
    @derive {Inspect, only: [:quic, :role, :control, :peer_lanes]}
    defstruct [
      :quic,
      # The rest is unset while the connection is pending.
      :role,
      :max_lanes,
      :max_handshake_bytes,
      :send_timeout,
      # The control stream, opened or accepted when first used
      :control,
      # From the peer's preface
      :peer_lanes,
      # :unsent | :sent | :broken. A partly written one can't be repeated or followed.
      preface: :unsent,
      # Received on the control stream but not yet returned
      buffer: ""
    ]

    @impl true
    def multi_lane?, do: true

    @impl true
    defdelegate validate!(opts, c), to: Options

    @impl true
    def listen(c) do
      case Quicx.listen(Keyword.fetch!(c.transport, :port), c.transport_opts) do
        {:ok, listener} -> {:ok, listener}
        {:error, reason} when is_atom(reason) -> {:error, reason}
        _ -> {:error, :tls_configuration_failed}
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

      case Quicx.connect(host, Keyword.fetch!(c.transport, :port), c.transport_opts) do
        {:ok, quic} -> {:ok, conn(quic, c)}
        {:error, {:tls, detail}} -> {:error, tls_error(detail)}
        {:error, _} -> {:error, :connect_failed}
      end
    end

    defp conn(quic, c),
      do: %__MODULE__{
        quic: quic,
        role: c.role,
        max_lanes: c.limits[:max_lanes] || 16,
        max_handshake_bytes: c.limits[:max_handshake_packet_bytes],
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
      preface = Record.encode(:preface, conn.max_lanes)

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
    defp early_lane?(%{role: :client}), do: false

    defp early_lane?(%{quic: quic}) do
      receive do
        {:quicx, ^quic, {:stream, _}} -> true
      after
        0 -> false
      end
    end

    defp read_frame(conn, deadline) do
      case next_record(conn) do
        {:ok, :preface, peer_lanes, rest} ->
          read_frame(%{conn | peer_lanes: peer_lanes, buffer: rest}, deadline)

        {:ok, :frame, frame, rest} ->
          {:ok, frame, %{conn | buffer: rest}}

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

    # The preface comes first, and only once.
    defp next_record(%{buffer: buffer} = conn) do
      expected = if conn.peer_lanes, do: :frame, else: :preface

      case Record.header(buffer) do
        {:ok, ^expected, length, rest} when length <= conn.max_handshake_bytes ->
          if byte_size(rest) < length do
            :more
          else
            {body, rest} = :erlang.split_binary(rest, length)
            with {:ok, value} <- Record.body(expected, body), do: {:ok, expected, value, rest}
          end

        :more ->
          :more

        _ ->
          {:error, :invalid_frame}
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
    def activate(_), do: raise("not implemented")

    @impl true
    def next(_), do: raise("not implemented")

    @impl true
    def send_message(_, _, _, _), do: raise("not implemented")

    @impl true
    def handle_message(_, _), do: raise("not implemented")

    @impl true
    def own_message?({tag, _, _}) when tag in [:quicx, :quicx_reply, :nodewire_quic], do: true
    def own_message?(_), do: false

    @impl true
    def await(_), do: raise("not implemented")

    @impl true
    def ordering_point(_, _), do: raise("not implemented")

    @impl true
    def allow_lanes(_), do: raise("not implemented")

    @impl true
    def close(conn, nil, _) do
      Quicx.close(conn.quic)
      :ok
    end

    def close(_, _, _), do: raise("not implemented")
  end
end
