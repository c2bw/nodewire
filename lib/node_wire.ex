defmodule NodeWire do
  @moduledoc """
  Authenticated, encrypted connections between Elixir agents and servers, over TLS or QUIC.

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
    * `:phases` — optional if every message has a [`:from`](protocols.html). Then all are
      allowed at any time, in one phase named `:ready`. Otherwise
      `initial: atom, ready: atom, states: map`. Each state maps to
      `%{incoming: [message_name], outgoing: [message_name], next: [phase]}`.
      Names must exist in every configured protocol; ready must be reachable.
    * `:transport` — `{:tls, options}` or `{:quic, options}`, with `:port`, client
      `:host` (string or charlist), and `:options` for `:ssl` or `quicx`. Servers may
      use port 0. Supply server `:certfile`/`:keyfile` and client trust roots such as
      `:cacertfile`. Clients verify the server's certificate and hostname by default;
      `verify: :verify_none` on TLS, or `verify: :none` on QUIC, disables server
      authentication. QUIC needs the optional `quicx` dependency, and raises without
      it. With a list, `[quic: options, tls: options]`, a server uses both, and
      a client [falls back](transports.html#falling-back) to the next if it can't reach the
      server. See [Choosing a transport](transports.html). `{:local, name: atom}` connects
      endpoints in the same node, see [Testing](testing.html).

  Optional settings:

    * `:name` — an OTP registered name; also the default supervisor child ID.
      Wrap the child spec with a distinct ID when supervising multiple unnamed
      endpoints of the same kind.
    * `:handler_args` — argument to handler `init/1`, default `nil`. State is
      recreated for each connection, including reconnects.
    * `:handshake` — `timeout_ms: 10_000, required_capabilities: []`.
    * `:tls_handshake_timeout_ms` — 5,000; a positive integer. Also applies to QUIC.
    * `:readiness_timeout_ms` — 35,000 after negotiation; reaching the ready
      phase cancels it. Heartbeats do not extend this deadline.
    * `:heartbeat` — `send_interval_ms` and `receive_timeout_ms`. Client defaults
      are 10,000 and `nil`; server defaults are `nil` and 30,000. `nil` disables
      the corresponding timer; other values must be positive integers.
    * `:send_timeout_ms` — 5,000 on TLS, 15,000 on QUIC. On TLS, how long one socket
      write, including a heartbeat, may block before the connection closes. It covers a
      whole message, so raise it to send large messages over slow links; see
      [Sending messages](sending-messages.html). On QUIC, how long the connection may go
      without progress on any message; see
      [Choosing a transport](transports.html#timeouts).
    * `:tcp_user_timeout_ms` — client, TLS on Linux only; raises with only QUIC. How
      long sent data may go unacknowledged before the connection closes. Defaults to
      30,000, or `:send_timeout_ms` if larger. `nil` leaves it to the operating system. See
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
      is best effort. `NodeWire.Server.subscribe/1` does more.

  On TLS, framing, active mode, packet limits and send timeouts are managed by
  NodeWire. Supplied `:active`, `:packet`, `:mode`, `:packet_size`, `:send_timeout`
  and `:send_timeout_close` values are overridden; use `:send_timeout_ms` instead.
  `:nodelay` defaults to `true`, and a server's `:backlog` to 1,024. On QUIC, options
  managed by NodeWire [raise](transports.html#options-that-differ).

  Unknown options, and options for the other kind of endpoint, raise `ArgumentError`.

  ## Limits

  | Option | Default |
  | --- | --- |
  | `:max_packet_bytes` | 16,777,216 |
  | `:max_handshake_packet_bytes` | 16,384 |
  | `:max_control_packet_bytes` | 16,384 |
  | `:max_connections` (server, all transports together) | 1,024 |
  | `:max_handshakes` (server, per transport) | 1,024 |
  | `:max_pending_messages` (per connection) | 256; on QUIC, four times `:max_lane_pending_messages` |
  | `:max_pending_bytes` (per connection) | 16,777,216, or `:max_packet_bytes` if larger; on QUIC, four times `:max_lane_pending_bytes` |
  | `:max_lane_pending_messages` (per lane) | 256 |
  | `:max_lane_pending_bytes` (per lane) | 16,777,216, or `:max_packet_bytes` if larger |
  | `:max_lanes` (QUIC, per connection) | 16 |
  | `:max_calls` (per connection, waiting for a reply) | 1,024 |
  | `:max_receive_bytes` (QUIC, per connection) | 67,108,864, or four times `:max_packet_bytes` if larger |

  A lane holds the messages that are [ordered](ordering.html) with each other: those of
  one group and key, those without an `:order`, or all with `order: :none`. On TLS, a
  lane limit you don't set is raised to match a larger limit for the connection.

  `:max_lanes` is how many lanes each side may use at a time, at most 1,024. The lower
  value of the two endpoints applies, so set the same on both. The lane for messages
  without an `:order` isn't counted, and `order: :none` messages use up to four.
  `:max_receive_bytes` limits the incoming messages held for the counted
  lanes, and can't be less than `:max_packet_bytes`. Both have no effect on TLS.

  Unknown limit names raise `ArgumentError`. A client also raises if its protocols
  and capabilities cannot fit `:max_handshake_packet_bytes`; raise that limit on
  both endpoints.

  A request above `:max_pending_bytes` or `:max_lane_pending_bytes` always returns
  `{:error, :busy}`. A handler's own sends are counted separately against the same
  limits, and wait instead. The JSON codec has further fixed bounds. See
  [Sending messages](sending-messages.html) for how these limits interact.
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
          | {:local, [{:name, atom()}]}
  @typedoc "Positive integer overrides for packet, concurrency and admission limits."
  @type limits :: [
          {:max_packet_bytes
           | :max_handshake_packet_bytes
           | :max_control_packet_bytes
           | :max_connections
           | :max_handshakes
           | :max_pending_messages
           | :max_pending_bytes
           | :max_lane_pending_messages
           | :max_lane_pending_bytes
           | :max_lanes
           | :max_receive_bytes
           | :max_calls, pos_integer()}
        ]
  @typedoc "Shared endpoint configuration; role-specific requirements are described above."
  @type options :: [
          {:protocols, [module()]}
          | {:handler, module()}
          | {:handler_args, term()}
          | {:name, GenServer.name()}
          | {:phases, phases()}
          | {:transport, transport() | [transport()]}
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
  @typedoc "How long to wait, and an optional ordering key."
  @type request_options :: [{:timeout_ms, timeout()} | {:key, term()}]
  @typedoc "Identifies a call to answer. Its contents are internal."
  @type from :: {NodeWire.Conn.t(), pos_integer(), atom()}
  @typedoc "The reply's payload, or why there is none."
  @type call_result :: {:ok, term()} | {:error, send_error() | :not_supported}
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
