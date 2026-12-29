defmodule NodeWire.Transport.TLS do
  @moduledoc false
  @behaviour NodeWire.Transport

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

  @impl true
  def multi_lane?, do: false

  @impl true
  def needs_finish?, do: false

  @impl true
  def validate!(opts, c) do
    # Erlang socket options may be bare atoms such as :inet6, which Keyword rejects.
    {tls, socket_flags} =
      opts
      |> Keyword.get(:options, [])
      |> Enum.split_with(&match?({key, _} when is_atom(key), &1))

    tls = if c.role == :client, do: Keyword.put_new(tls, :verify, :verify_peer), else: tls

    if c.role == :client and Keyword.fetch!(tls, :verify) not in [:verify_peer, :verify_none],
      do: raise(ArgumentError, "client TLS verify must be :verify_peer or :verify_none")

    %{tls: tls, socket_flags: socket_flags}
  end

  @impl true
  def listen(c) do
    result =
      try do
        :ssl.listen(
          Keyword.fetch!(c.transport, :port),
          socket_options(c, :handshake)
          |> Keyword.put(:reuseaddr, true)
          # Erlang's default of 5 drops connections when many clients arrive together.
          |> Keyword.put_new(:backlog, 1024)
          |> Kernel.++(extra_socket_options(c))
        )
      rescue
        _ -> {:error, :tls_configuration_failed}
      end

    case result do
      {:ok, socket} -> {:ok, socket}
      # Socket errors, such as a port already in use or not permitted.
      {:error, reason} when is_atom(reason) -> {:error, reason}
      _ -> {:error, :tls_configuration_failed}
    end
  end

  @impl true
  def port(listener) do
    {:ok, {_, port}} = :ssl.sockname(listener)
    port
  end

  @impl true
  def close_listener(listener) do
    :ssl.close(listener)
    :ok
  end

  # Erlang reads the files for each connection, but caches them for the whole node.
  @impl true
  def reload_certs(_, _), do: :ssl.clear_pem_cache()

  @impl true
  def accept(listener) do
    case :ssl.transport_accept(listener) do
      {:ok, socket} -> {:ok, %{socket: socket}}
      {:error, reason} when reason in @transient_accept_errors -> {:retry, reason}
      {:error, reason} -> {:error, reason}
    end
  end

  @impl true
  def handshake(%{socket: socket}, c) do
    case :ssl.handshake(socket, c.tls_timeout) do
      {:ok, socket} -> {:ok, conn(socket, c)}
      _ -> {:error, :tls_handshake_failed}
    end
  end

  # Closing an unstarted TLS state machine may postpone the close call. Changing
  # its controlling process to a short-lived owner makes ownership death terminal.
  # The acceptor waits for this one closer; rejection never creates an unbounded pool.
  @impl true
  def discard(%{socket: socket}) do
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

  @impl true
  def connect(c) do
    host = Keyword.fetch!(c.transport, :host) |> to_charlist()

    options =
      socket_options(c, :handshake)
      |> Keyword.put(:server_name_indication, host)
      |> Keyword.put(:customize_hostname_check,
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      )
      |> Kernel.++(extra_socket_options(c))

    case :ssl.connect(host, Keyword.fetch!(c.transport, :port), options, c.tls_timeout) do
      {:ok, socket} -> {:ok, conn(socket, c)}
      {:error, reason} -> {:error, connect_error(reason)}
    end
  end

  defp connect_error({:tls_alert, {alert, _}}) when alert in @verification_alerts,
    do: :tls_verification_failed

  defp connect_error({:tls_alert, _}), do: :tls_handshake_failed
  defp connect_error(_), do: :connect_failed

  defp conn(socket, c), do: %{socket: socket, max_packet_bytes: c.limits[:max_packet_bytes]}

  @impl true
  def controlling_process(%{socket: socket}, pid), do: :ssl.controlling_process(socket, pid)

  @impl true
  def peername(conn), do: :ssl.peername(conn.socket)

  @impl true
  def recv_control(conn, timeout) do
    case :ssl.recv(conn.socket, 0, timeout) do
      {:ok, frame} -> {:ok, frame, conn}
      {:error, reason} when is_atom(reason) -> {:error, reason, conn}
      _ -> {:error, :recv_failed, conn}
    end
  end

  @impl true
  def send_control(conn, frame) do
    case :ssl.send(conn.socket, frame) do
      :ok -> {:ok, conn}
      {:error, reason} when is_atom(reason) -> {:error, reason, conn}
      _ -> {:error, :send_failed, conn}
    end
  end

  @impl true
  def activate(conn) do
    :ok = :ssl.setopts(conn.socket, packet_size: conn.max_packet_bytes)
    conn
  end

  @impl true
  def next(conn) do
    :ssl.setopts(conn.socket, active: :once)
    conn
  end

  @impl true
  def send_message(conn, _lane, _ref, frame) do
    with {:error, _, conn} <- send_control(conn, frame), do: {:error, conn}
  end

  @impl true
  def handle_message({:ssl, socket, frame}, %{socket: socket} = conn),
    do: {[{:frame, frame}], conn}

  def handle_message({:ssl_closed, socket}, %{socket: socket} = conn),
    do: {[{:closed, :transport_closed}], conn}

  def handle_message({:ssl_error, socket, _}, %{socket: socket} = conn),
    do: {[{:closed, :transport_closed}], conn}

  def handle_message(_, _), do: :unknown

  @impl true
  def own_message?(message)
      when is_tuple(message) and elem(message, 0) in [:ssl, :ssl_closed, :ssl_error, :ssl_passive],
      do: true

  def own_message?(_), do: false

  @impl true
  def await(_), do: raise("TLS has no pending writes")

  @impl true
  def ordering_point(conn, _), do: conn

  @impl true
  def allow_lanes(conn), do: conn

  @impl true
  def close(conn, last_frame, timeout_ms) do
    # The system still delivers what was sent before a close, so :finish needs nothing.
    if is_binary(last_frame), do: :ssl.send(conn.socket, last_frame)
    # OTP 29 ignores the timeout once connected, and waits up to 5 s for the peer.
    :ssl.close(conn.socket, timeout_ms)
    :ok
  end

  def socket_options(c, stage) do
    max =
      if stage == :handshake,
        do: c.limits[:max_handshake_packet_bytes],
        else: c.limits[:max_packet_bytes]

    c.transport_opts.tls
    |> Keyword.drop([:active, :packet, :mode, :packet_size])
    # Otherwise a small message can wait 40 ms for the peer to acknowledge the last one.
    |> Keyword.put_new(:nodelay, true)
    |> Keyword.merge(
      mode: :binary,
      active: false,
      packet: 4,
      packet_size: max,
      send_timeout: c.send_timeout,
      send_timeout_close: true
    )
  end

  # Bare flags and raw options are not keyword pairs: append them after any Keyword
  # operations on socket_options/2.
  def extra_socket_options(c), do: c.transport_opts.socket_flags ++ tcp_user_timeout_option(c)

  # TCP_USER_TIMEOUT. The option numbers are Linux's, so other systems are skipped.
  defp tcp_user_timeout_option(%{role: :server}), do: []

  defp tcp_user_timeout_option(%{tcp_user_timeout: ms}) do
    if ms && :os.type() == {:unix, :linux},
      do: [{:raw, 6, 18, <<ms::native-32>>}],
      else: []
  end
end
