defmodule NodeWire.Transport do
  @moduledoc false

  @type lane :: :default | :none | {group :: atom(), :unkeyed | {:key, term()}}
  @type conn :: term()
  @type event ::
          {:frame, binary()}
          | {:sent, reference()}
          | {:send_failed, reference()}
          | {:closed, atom()}

  @callback multi_lane?() :: boolean()
  # Whether sent messages are lost if their session dies before the peer has them. If so,
  # sessions are finished before they, their client or their server are stopped.
  @callback needs_finish?() :: boolean()
  # The result is kept as config.transport_opts.
  @callback validate!(opts :: keyword(), NodeWire.Config.t()) :: term()

  @callback listen(NodeWire.Config.t()) :: {:ok, listener :: term()} | {:error, atom()}
  @callback port(listener :: term()) :: :inet.port_number()
  @callback close_listener(listener :: term()) :: :ok
  # Reads the certificate and key files again, for new connections.
  @callback reload_certs(listener :: term(), NodeWire.Config.t()) :: :ok | {:error, term()}
  @callback accept(listener :: term()) ::
              {:ok, pending :: term()} | {:retry, atom()} | {:refused, atom()} | {:error, term()}
  # Leaves the pending connection open when it fails, so that the caller can report the
  # failure before close/3, which may wait for the peer.
  @callback handshake(pending :: term(), NodeWire.Config.t()) :: {:ok, conn()} | {:error, atom()}
  @callback discard(pending :: term()) :: :ok
  @callback connect(NodeWire.Config.t()) :: {:ok, conn()} | {:error, atom()}
  @callback controlling_process(pending_or_conn :: term(), pid()) :: :ok | {:error, term()}
  @callback peername(conn()) ::
              {:ok, {:inet.ip_address(), :inet.port_number()}} | {:error, term()}

  @callback recv_control(conn(), timeout()) :: {:ok, binary(), conn()} | {:error, atom(), conn()}
  @callback send_control(conn(), binary()) :: {:ok, conn()} | {:error, atom(), conn()}
  # Negotiation succeeded: use the full packet limit.
  @callback activate(conn()) :: conn()

  # Asks for one more application frame.
  @callback next(conn()) :: conn()
  @callback send_message(conn(), lane(), reference(), binary()) ::
              {:ok, conn()} | {:pending, conn()} | {:error, conn()}
  @callback handle_message(term(), conn()) :: {[event()], conn()} | :unknown
  # Recognizes any connection's messages, by shape.
  @callback own_message?(term()) :: boolean()
  # Blocks until one pending write settles.
  @callback await(conn()) :: {[event()], conn()}
  # The sender is entering or leaving its ready phase.
  @callback ordering_point(conn(), :enter | :leave) :: conn()
  # The receiver became ready for the first time.
  @callback allow_lanes(conn()) :: conn()

  # The last frame is CLOSE after activate/1 and REJECT before it. It must reach the
  # peer if it can. With :finish, so must the messages sent before, but no frame follows.
  # nil closes at once. Also closes a pending connection whose handshake failed.
  @callback close(
              pending_or_conn :: term(),
              last_frame :: binary() | :finish | nil,
              timeout_ms :: non_neg_integer()
            ) :: :ok

  @spec resolve!(term()) :: {module(), keyword()}
  def resolve!({:tls, opts}), do: {NodeWire.Transport.TLS, opts}

  # The adapter is only compiled when quicx is available.
  def resolve!({:quic, opts}) do
    if Code.ensure_loaded?(NodeWire.Transport.QUIC),
      do: {NodeWire.Transport.QUIC, opts},
      else:
        raise(
          ArgumentError,
          "the :quic transport needs {:quicx, \"~> 0.1.3\"} in your dependencies"
        )
  end

  def resolve!({module, opts}) when is_atom(module) do
    if Code.ensure_loaded?(module) and function_exported?(module, :multi_lane?, 0),
      do: {module, opts},
      else: raise(ArgumentError, "unknown transport")
  end

  def resolve!(_), do: raise(ArgumentError, "unknown transport")

  # The name used in snapshots and telemetry.
  @spec name(module()) :: atom()
  def name(NodeWire.Transport.TLS), do: :tls
  def name(NodeWire.Transport.QUIC), do: :quic
  def name(module), do: module
end
