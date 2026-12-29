defmodule NodeWire do
  @moduledoc """
  Authenticated TLS connections between Elixir agents and servers.

  Define messages with `NodeWire.Protocol`, implement `NodeWire.Handler`, and
  supervise a `NodeWire.Server` or `NodeWire.Client`.
  [Getting started](getting-started.html) has a complete example. This page lists
  every endpoint option and default.

  ## Endpoint options

  Both endpoints require:

    * `:protocols` — one to eight compiled protocol modules, with unique versions
      in one family. The highest compatible version and codec are negotiated.
    * `:handler` — a compiled handler module. Servers require `authenticate/3`;
      clients require `handshake_data/2` in addition to the shared callbacks.
    * `:phases` — `initial: atom, ready: atom, states: map`. Each state maps to
      `%{incoming: [message_name], outgoing: [message_name], next: [phase]}`.
      Names must exist in every configured protocol; ready must be reachable.
    * `:transport` — `{:tls, options}` with `:port`, client `:host` (string or
      charlist), and `:options` containing SSL options. Servers may use port 0.
      Supply server `:certfile`/`:keyfile` and client trust roots such as
      `:cacertfile`. Client verification defaults to `:verify_peer` with hostname
      matching and SNI. Explicit `:verify_none` disables server authentication.

  Optional settings:

    * `:name` — an OTP registered name; also the default supervisor child ID.
      Wrap the child spec with a distinct ID when supervising multiple unnamed
      endpoints of the same kind.
    * `:handler_args` — argument to handler `init/1`, default `nil`. State is
      recreated for each connection, including reconnects.
    * `:handshake` — `timeout_ms: 10_000, required_capabilities: []`.
    * `:tls_handshake_timeout_ms` — 5,000; a positive integer.
    * `:readiness_timeout_ms` — 35,000 after negotiation; reaching the ready
      phase cancels it. Heartbeats do not extend this deadline.
    * `:heartbeat` — `send_interval_ms` and `receive_timeout_ms`. Client defaults
      are 10,000 and `nil`; server defaults are `nil` and 30,000. `nil` disables
      the corresponding timer; other values must be positive integers.
    * `:send_timeout_ms` — 5,000; how long one socket write, including a
      heartbeat, may block before the connection closes. Raise it to send large
      messages over slow links; see [Sending messages](sending-messages.html).
    * `:tcp_user_timeout_ms` — client, Linux only; how long sent data may go
      unacknowledged before the connection closes. Defaults to 30,000, or
      `:send_timeout_ms` if larger. `nil` leaves it to the operating system. See
      [Connection lifecycle](connection-lifecycle.html#detecting-a-lost-server).
    * `:limits` — positive integer overrides listed below.
    * `:reconnect` — client `enabled: true, initial_interval_ms: 1_000,
      interval_ms: 20_000`. Retry delays double from the first value up to the
      second, with some randomness.
    * `:reconnect_policy` — client map of at most 32 reason atoms to `:transient`
      or `:permanent`. Every reason is retried by default. See
      [Connection lifecycle](connection-lifecycle.html#reconnecting).
    * `:lifecycle_observer` — server PID or registered name receiving
      `{:nodewire, :connected | :ready | :disconnected, conn, reason}`. Delivery
      is best effort; reconcile with `NodeWire.Server.connections/1`.

  SSL framing, active mode, packet limits and send timeouts are managed by
  NodeWire. Supplied `:active`, `:packet`, `:mode`, `:packet_size`, `:send_timeout`
  and `:send_timeout_close` values are overridden; use `:send_timeout_ms` instead.
  `:nodelay` defaults to `true`, and a server's `:backlog` to 1,024.

  Unknown options, and options for the other kind of endpoint, raise `ArgumentError`.

  ## Limits

  | Option | Default |
  | --- | --- |
  | `:max_packet_bytes` | 16,777,216 |
  | `:max_handshake_packet_bytes` | 16,384 |
  | `:max_control_packet_bytes` | 16,384 |
  | `:max_connections` (server) | 1,024 |
  | `:max_handshakes` (server) | 1,024 |
  | `:max_pending_messages` (per connection) | 256 |
  | `:max_pending_bytes` (per connection) | 16,777,216, or `:max_packet_bytes` if larger |

  Unknown limit names raise `ArgumentError`. A client also raises if its protocols
  and capabilities cannot fit `:max_handshake_packet_bytes`; raise that limit on
  both endpoints.

  A request above `:max_pending_bytes` always returns `{:error, :busy}`. The JSON
  codec has further fixed bounds. See [Sending messages](sending-messages.html)
  for how these limits interact.
  """

  @typedoc "A declared message name and its application payload."
  @type message :: {atom(), term()}
  @typedoc "Application phase name."
  @type phase :: atom()
  @typedoc "Allowed incoming messages, outgoing messages and next phases."
  @type phase_policy :: %{incoming: [atom()], outgoing: [atom()], next: [phase()]}
  @typedoc "Initial and ready phases plus the transition graph."
  @type phases :: [
          {:initial, phase()} | {:ready, phase()} | {:states, %{phase() => phase_policy()}}
        ]
  @typedoc "Endpoint address, and the options of `:ssl` for TLS or of `quicx` for QUIC."
  @type transport ::
          {:tls,
           [
             {:host, String.t() | charlist()}
             | {:port, :inet.port_number()}
             | {:options, [:ssl.tls_option() | :gen_tcp.option() | atom()]}
           ]}
          | {:quic,
             [
               {:host, String.t() | charlist() | :inet.ip_address()}
               | {:port, :inet.port_number()}
               | {:options, keyword()}
             ]}
  @typedoc "Positive integer overrides for packet, concurrency and admission limits."
  @type limits :: [
          {:max_packet_bytes
           | :max_handshake_packet_bytes
           | :max_control_packet_bytes
           | :max_connections
           | :max_handshakes
           | :max_pending_messages
           | :max_pending_bytes, pos_integer()}
        ]
  @typedoc "Shared endpoint configuration; role-specific requirements are described above."
  @type options :: [
          {:protocols, [module()]}
          | {:handler, module()}
          | {:handler_args, term()}
          | {:name, GenServer.name()}
          | {:phases, phases()}
          | {:transport, transport()}
          | {:handshake, [{:timeout_ms, pos_integer()} | {:required_capabilities, [String.t()]}]}
          | {:tls_handshake_timeout_ms, pos_integer()}
          | {:readiness_timeout_ms, pos_integer()}
          | {:send_timeout_ms, pos_integer()}
          | {:tcp_user_timeout_ms, pos_integer() | nil}
          | {:heartbeat, [{:send_interval_ms | :receive_timeout_ms, pos_integer() | nil}]}
          | {:limits, limits()}
          | {:reconnect,
             [{:enabled, boolean()} | {:initial_interval_ms | :interval_ms, pos_integer()}]}
          | {:reconnect_policy, %{optional(atom()) => :transient | :permanent}}
          | {:lifecycle_observer, pid() | atom()}
        ]
  @typedoc "Local dispatch wait in milliseconds, or `:infinity`."
  @type call_options :: [{:timeout_ms, timeout()}]
  @typedoc """
  Dispatch timeout, optional tag passed to `c:NodeWire.Handler.handle_sent/3`, and
  optional ordering key for a message with a named `:order` group.
  """
  @type send_options :: [{:timeout_ms, timeout()} | {:on_sent, term()} | {:key, term()}]
  @typedoc "Pre-write rejection or an explicitly unknown delivery outcome."
  @type send_error ::
          :not_connected
          | :not_ready
          | :busy
          | :stale_connection
          | {:message_not_allowed, phase()}
          | {:invalid_outbound, atom() | NodeWire.Error.t()}
          | {:outcome_unknown, term()}
  @typedoc "Local write/tracking result; never a remote execution acknowledgment."
  @type send_result :: :ok | {:error, send_error()}
end
