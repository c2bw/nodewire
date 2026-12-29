defmodule NodeWire.Transport.QUIC.Options do
  @moduledoc false

  @managed [
    :alpn,
    :max_streams,
    :max_uni_streams,
    :max_bidi_streams,
    :datagrams,
    :early_data,
    :handshake_timeout,
    :max_pending_handshakes,
    :timeout
  ]

  @stream_window 1_048_576

  # What quicx allows.
  @stream_windows 1024..67_108_864
  @max_connection_window 268_435_456
  @max_pending_handshakes 65_536
  @max_lanes 32_766

  # Takes the transport options, and returns all of those for Quicx.listen/2 or
  # Quicx.connect/3. Errors never contain values, which may be secret.
  @spec validate!(keyword(), NodeWire.Config.t()) :: keyword()
  def validate!(transport, c) do
    check_address!(transport, c.role)
    opts = Keyword.get(transport, :options, [])

    unless Keyword.keyword?(opts),
      do: raise(ArgumentError, "QUIC options must be a keyword list")

    managed = Enum.filter(Keyword.keys(opts), &(&1 in @managed))

    if managed != [],
      do: raise(ArgumentError, "QUIC options managed by NodeWire: #{inspect(managed)}")

    if Keyword.has_key?(c.opts, :tcp_user_timeout_ms),
      do: raise(ArgumentError, ":tcp_user_timeout_ms doesn't apply to QUIC")

    check_tls_style!(opts, c.role)

    max_lanes = c.limits[:max_lanes] || 16

    if max_lanes > @max_lanes,
      do: raise(ArgumentError, "QUIC allows at most #{@max_lanes} :max_lanes")

    opts
    |> put_windows(max_lanes)
    |> Keyword.merge(
      alpn: ["nodewire/1"],
      # Credit for a finished lane can return after its DONE.
      max_uni_streams: 2 * max_lanes + 2,
      max_bidi_streams: 1,
      datagrams: false
    )
    |> put_role_options(c)
  end

  # Fetching a missing one later would raise with all options in the error.
  defp check_address!(transport, role) do
    host = transport[:host]

    if role == :client and not (is_binary(host) or is_list(host) or is_tuple(host)),
      do: raise(ArgumentError, "QUIC clients need a :host")

    # Only a server can let the system choose.
    lowest = if role == :server, do: 0, else: 1

    unless transport[:port] in lowest..65_535,
      do: raise(ArgumentError, "QUIC #{role}s need a :port from #{lowest} to 65535")
  end

  # Options written for :ssl would otherwise only fail once connecting.
  defp check_tls_style!(opts, role) do
    if role == :client and Keyword.get(opts, :verify, :peer) not in [:peer, :none],
      do: raise(ArgumentError, "QUIC clients take verify: :peer or verify: :none")

    if role == :server and Keyword.has_key?(opts, :verify),
      do:
        raise(
          ArgumentError,
          "QUIC servers take :verify_client instead of :verify; verify: :none is for clients"
        )

    for key <- [:certfile, :keyfile, :cacertfile],
        is_list(opts[key]),
        do: raise(ArgumentError, "QUIC option #{inspect(key)} must be a string, not a charlist")
  end

  # Unread lanes must leave credit for the default lane and the control stream.
  defp put_windows(opts, max_lanes) do
    stream = Keyword.get(opts, :stream_window, @stream_window)

    unless stream in @stream_windows,
      do: raise(ArgumentError, "QUIC :stream_window must be in #{inspect(@stream_windows)}")

    needed = (max_lanes + 2) * stream
    connection = Keyword.get(opts, :connection_window, needed)

    if needed > @max_connection_window,
      do:
        raise(
          ArgumentError,
          "#{max_lanes} lanes with this :stream_window need a :connection_window of #{needed}, " <>
            "above the maximum of #{@max_connection_window}; lower :max_lanes or :stream_window"
        )

    unless connection in needed..@max_connection_window,
      do:
        raise(
          ArgumentError,
          "QUIC :connection_window must be from #{needed} to #{@max_connection_window}"
        )

    Keyword.merge(opts, stream_window: stream, connection_window: connection)
  end

  # Otherwise quicx's idle timeout drops quiet connections without heartbeats.
  defp put_role_options(opts, %{role: :client} = c),
    do:
      opts
      |> Keyword.put_new(:keep_alive_interval, 10_000)
      |> Keyword.put(:timeout, c.tls_timeout)

  defp put_role_options(opts, %{role: :server} = c),
    do:
      Keyword.merge(opts,
        handshake_timeout: c.tls_timeout,
        max_pending_handshakes: min(c.limits[:max_handshakes], @max_pending_handshakes)
      )
end
