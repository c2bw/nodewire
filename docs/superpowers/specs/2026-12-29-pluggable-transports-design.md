# NodeWire 0.2.0: pluggable transports and QUIC

Status: approved 2026-12-29. Mixed transports on one server are deferred to 0.3.

Items marked **[call]** were not discussed. They are proposals made while writing
this document, and are the parts most worth checking.

## Intent

NodeWire should be an abstraction for communication between nodes. The user picks the
transport. Everything above it (protocols, handlers, phases, reconnects, sends) stays
the same.

There is no external need driving this; it is a direction the author wants for the
library. That favors a clean boundary over a quick QUIC port.

### Goals

- TLS over TCP and QUIC, chosen in configuration, with the same handlers on both.
- QUIC uses several streams, so a large transfer doesn't hold up other messages or
  heartbeats.
- Ordering is a high-level choice: per message type, with an optional key per send.
- Another transport can be added without changing the session.

### Non-goals

- Peer-to-peer or mesh connections. Agents still connect to a server.
- Unreliable messages (QUIC datagrams), 0-RTT data and resuming a session.
- Running handler callbacks in parallel. There is still one process per connection.
- Several transports on one server, or falling back from QUIC to TLS. **[call]**
- A documented public API for third-party transports. The boundary is internal until
  a third transport has tested it. **[call]**

### What would make this a failure

- An application that works on TLS breaks on QUIC without having opted out of ordering.
  One known exception is ending a connection abruptly, see "Closing".
- TLS users lose reliability, or have to install QUIC.
- One stalled transfer on QUIC still blocks everything else.

## Constraints

- Elixir 1.18+ and OTP 27+, as today.
- QUIC uses `quicx` (`~> 0.1.3`) as an **optional** dependency. It is a Rust NIF, and is
  precompiled for Linux (x86_64, ARM64) and Apple Silicon.
- On TLS, 0.2.0 can talk to 0.1.x in both directions. The bytes on the wire don't change.
- Messages are never resent. `:ok` still means "handed to the local transport".

## Approaches considered

| | Trade-off | |
| --- | --- | --- |
| **A. The boundary carries whole messages** | Adapters own framing and streams, so each does more work. TLS keeps `packet: 4`, and message-based transports fit | **Chosen** |
| B. The boundary carries byte streams | Framing is written once, but WebSocket fits badly and TLS has to imitate streams | |
| C. Our own streams over any transport | One lost TCP packet still stalls everything, and it repeats what QUIC does | Ruled out |

QUIC libraries: `quicx` was chosen over `quic` (pure Erlang). `quicx` reports when each
write finishes. In `quic`, all streams share one send queue, so a stalled one can get
the others refused.

The code is refactored, not rewritten, because the current tests capture many
reconnect and failure fixes.

## Public API

### Choosing a transport

```elixir
transport: {:tls,  [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]]}
transport: {:quic, [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]]}
```

`:options` go to the underlying library: `:ssl` or `quicx`. Certificate file options
have the same names in both. Others differ (`verify: :verify_none` and `verify: :none`),
and NodeWire doesn't translate them. **[call]**

- `{:quic, _}` without `quicx` installed raises `ArgumentError` naming the missing
  dependency.
- `:tcp_user_timeout_ms` raises with QUIC.
- `NodeWire.Conn` gains `:transport`, either `:tls` or `:quic`.
- `NodeWire.Server.port/1` returns the UDP port on QUIC.

### Choosing the order

```elixir
message(:job, id: 1)                     # the default ordered group
message(:chunk, id: 2, order: :files)    # ordered within :files
message(:metric, id: 3, order: :none)    # may arrive in any order
```

```elixir
NodeWire.Client.send(client, {:chunk, chunk}, key: "file-7")
{:send, {:chunk, chunk}, key: "file-7"}  # as a handler action; combines with :tag
```

| Declaration | Guarantee |
| --- | --- |
| No `order:` | Arrives in the order sent, among all such messages |
| `order: :files` | Ordered with other `:files` messages sent without a key |
| `order: :files` with a key | Ordered with `:files` messages that have the same key |
| `order: :none` | None |

- A key is any term. It stays local and never crosses the network.
- A key on a message without a named group returns
  `{:error, {:invalid_outbound, :key_not_supported}}`, on every transport.
- `:default` can't be used as a group name.
- Order is decided by the sender alone, so changing it doesn't need a new protocol
  version. The receiver's handler must of course tolerate it.
- On TLS everything arrives in order whatever is declared. The guide must say plainly
  that TLS won't reveal a wrong `order:`, and recommend testing on QUIC.

### Phases are ordering points **[call]**

Without this rule, a message could overtake the phase change that permits it, and the
receiver would close the connection.

1. While the sender is outside its ready phase, everything it sends is ordered.
2. Everything sent before the sender enters or leaves the ready phase arrives before
   anything sent after.
3. Messages outside the default group wait until the receiver first becomes ready, or
   until rule 2 requires them to be delivered. In the second case they are checked
   against the receiver's current phase, as on TLS.
4. A graceful close is also an ordering point: messages sent before it arrive first,
   if they can within the close deadline. The receiver handles everything that arrived
   before it reports the closure, with the peer's reason, as on TLS. Closing therefore
   takes as long as its handlers need, with two exceptions that drop the messages not yet
   handled. One is a handler that is waiting at a send limit when the connection is lost.
   The other is a backlog that outlasts `receive_timeout_ms`: no more heartbeats arrive, so
   the connection ends with `:heartbeat_timeout`. Several more messages may be handled
   after the limit first, usually more of them on QUIC.

### Heartbeats

Before a receive timeout ends the connection, a heartbeat that is already in the mailbox,
or held by the adapter, is counted. When the timer fires, the session goes through its
mailbox twice more, and a heartbeat found on the way resets it. Otherwise heartbeats that arrived during a long
callback would count for nothing. This holds on both transports.

On TLS, heartbeats still wait behind messages, as in 0.1.3. A handler whose backlog
outlasts `receive_timeout_ms` loses the connection there, also without a close.

### Sending

`send` waits for its own message, but no longer blocks the connection. While one group
is stalled, others continue.

One visible change, on every transport: `handle_sent/3` still runs after its message is
written and before `send` returns, but later actions or messages may now run first.
Previously it always ran before the next one. On TLS writes finish immediately, so in
practice this only shows on QUIC.

## Architecture

```
 Handler, Protocol, Negotiation, Client, Registry   no transport knowledge
 Session          handshake, phases, heartbeats, callbacks, pending sends
 ──────────────── NodeWire.Transport behaviour ────────────────
 Transport.TLS                Transport.QUIC
                              Transport.QUIC.Lanes   pure scheduling, no I/O
```

A **lane** is one ordered queue. The session names a lane for each message:
`:default`, `{group, key}` or `:none`. TLS ignores the name.

### The transport behaviour

Exact names are left to the builder. These are the responsibilities:

| Operation | Contract |
| --- | --- |
| Validate options | At startup, with the role and limits; raises `ArgumentError` |
| Listen, accept, handshake, port | Handshakes never hold up accepting. Accept errors are classed as retryable, one failed peer, or closed |
| Connect | Blocks up to the TLS deadline. Errors map to `:connect_failed`, `:tls_verification_failed` or `:tls_handshake_failed` |
| Change owner | From acceptor to worker to session |
| Receive a control frame | Blocking with a deadline; used only during the handshake |
| Send a control frame | HELLO, ACCEPT, REJECT and HEARTBEAT |
| Send a message `(lane, frame, ref)` | Done, pending or failed. Never waits for the network, except on TLS |
| Handle a process message | Returns frames, completed refs or closure, or says the message isn't its own |
| Ask for the next frame | One application frame at a time, replacing `active: :once` |
| Ordering point | Called when the sender enters or leaves ready |
| Allow lanes | Called when the receiver first becomes ready |
| Close | At once, or within a deadline: after a last CLOSE or REJECT frame, or only once what was sent has arrived |

The session must not mention `:ssl` or `Quicx`. A message left over from an old
connection must be recognized and dropped, not passed to `handle_info/3`. The same check
replaces the `reserved_message?/1` list.

### Pending sends and queue limits

- The session keeps `ref => {caller, tag, admission token}` for unfinished sends. When a
  send completes it runs `handle_sent/3`, replies and releases the token.
- If the connection ends first, callers get `{:outcome_unknown, :connection_lost}`.
- A failed write closes the connection with `:transport_closed`, as today. Part of a
  message may be on the stream, so the lane can't continue.
- New limits `:max_lane_pending_messages` (256) and `:max_lane_pending_bytes` (16 MiB,
  or `:max_packet_bytes` if larger) stop one stalled lane from using the whole
  allowance. `:max_pending_messages` and `:max_pending_bytes` remain the totals for the
  connection. On QUIC their defaults become four times the lane limits; on TLS they
  don't change, and an unset lane limit is raised to a larger total.
  Limits set by the user always apply as given. **[call]**
- Handler actions don't count toward admission today, and are held back only because
  writes block. When a handler's unfinished sends exceed a lane's limits, or the
  connection's summed over all lanes, the session blocks until they no longer do, which
  is today's behavior. The send that passes a limit is the one that waits. Without this,
  a handler could fill memory. **[call]**
- Handler and caller sends are counted separately, so together they can reach about twice
  the total. If both sides' handlers wait at once, neither reads, and the connection
  closes after `send_timeout_ms`. TLS does the same, with larger amounts.

## TLS adapter

Same options, framing, timeouts and error mapping as 0.1.3. Sends complete at once, and
ordering points and lanes do nothing. Existing lifecycle, recovery and TLS tests must
pass with only mechanical changes.

## QUIC adapter

### Streams

| Stream | Opened by | Carries |
| --- | --- | --- |
| Control | Client, bidirectional | Preface, handshake, heartbeats, lane bookkeeping. Highest priority |
| Default lane | Each side, unidirectional | The default group and everything sent outside ready, plus CLOSE |
| Other lanes | Each side, unidirectional, as needed | One group and key each, or `:none` messages |

ALPN is `nodewire/1`. Each side starts the control stream with a preface holding a
version and the number of lanes it accepts. NodeWire's own HELLO and ACCEPT don't change.
On every stream, records are a type byte, a 32-bit length and a body.

The server doesn't read lanes until negotiation succeeds, so an unauthenticated client
can't deliver messages. It refuses a client that opens a lane before ACCEPT, as honest
ones never do. It can't check while `authenticate/3` runs, so until then such a client
can fill the connection's receive window.

Only the latest heartbeat that the session hasn't handled yet is kept, so that a peer
can't fill memory with them while a handler waits.

### Lane lifecycle **[call]**

Keys such as file names are unbounded, but streams aren't, so lanes have to be reused
without breaking order:

- Each side opens at most the number of lanes the peer accepts, 16 by default
  (`:max_lanes`), and no more than its own limit, as its send window is sized for that.
  Lanes are numbered by the sender.
- An idle lane is finished after a second, or sooner if another lane needs its place.
- After reading a finished lane to its end and handing over its messages, the receiver
  replies DONE with the lane's number on the control stream.
- Until DONE arrives, the sender still counts the lane, and queues new messages for the
  same key. The key can then open a new lane. This stops a new stream from overtaking
  the old one, and limits what the sender must remember.
- If every lane is busy, messages for a new key wait their turn, and the lane open longest
  is retired: it writes what it already has, then finishes. New messages for its own key
  wait behind the others. Without this, a lane that always has something queued would
  keep its place forever. Only as many lanes are retired as there are waiting keys that
  no other lane is about to make room for.
- `:none` messages use up to 4 reusable lanes (fewer if `:max_lanes` is lower), choosing the one with the least queued.

### Ordering points on the wire **[call]**

- **Entering ready:** each lane begins with the number of default-lane messages sent
  before the sender became ready. The receiver doesn't read the lane until it has
  handled that many.
- **Leaving ready, or closing:** the sender writes SYNC with the number of lanes opened so
  far on the default lane, and finishes each lane once its messages are written. The
  receiver reads no further on the default lane until all of those have ended. Heartbeats
  are unaffected. Reaching SYNC lets the receiver read lanes even if it isn't ready yet.
  Otherwise the message that would make it ready could be stuck behind the SYNC.
- **SYNC comes first:** it doesn't wait for the lanes to finish. A large write completes
  only once the receiver reads it, which a receiver that isn't ready does only after SYNC.
  Messages still waiting for a lane get one as others are done, and each time that opens
  more lanes the sender writes another SYNC with the new number. Later work is held until
  no message waits and every lane is finished.
- **Entering ready again:** the number a lane begins with doesn't count SYNCs. If no
  default-lane message was sent since the last SYNC, the receiver could read a new lane
  before reaching that SYNC. In that case the sender opens no lane until DONE has arrived
  for all the earlier ones.

### Flow control

Lanes that wait unread still use up the connection's receive window. Too small a window
could leave the control stream with no credit, and heartbeats would then fail.

- NodeWire sets `connection_window` to at least `(max_lanes + 2) * stream_window`.
  `stream_window` defaults to 1 MiB, giving 18 MiB. Smaller user values raise, as do
  combinations above the 256 MiB that `quicx` allows.
- `connection_window` is also the send window. A peer with a larger `stream_window` can
  let unread lanes fill it, which delays heartbeats. Both sides should use the same
  values. This is documented, not solved.
- Incomplete messages could need `max_lanes * max_packet_bytes`. The numbered lanes
  instead share a receive budget (`:max_receive_bytes`, by default four times 16 MiB, or
  four times `:max_packet_bytes` if that is larger). A lane reserves a message's full
  length before reading the rest of its body, or waits. Reservations are first come,
  first served, and any legal message fits, so this can't deadlock. A message that has
  already arrived whole needs no reservation.
- The default lane doesn't use this budget. It may always hold one incomplete message of
  up to `:max_packet_bytes`, so a stalled transfer on another lane can't leave it
  without room. It still waits at ordering points.
- A connection therefore buffers at most `:max_receive_bytes` plus `:max_packet_bytes`,
  plus one chunk of up to 64 KiB per stream. That counts message bytes. The memory
  behind them can be about 1.5 times as much, because buffers grow in steps.
- Lanes with complete messages are served in turn, so a busy one can't starve the rest.
- The QUIC stream limit is set to twice `:max_lanes` plus two, because `quicx` opens
  streams synchronously and returned credit can arrive after DONE. If opening with a
  zero timeout still reports none available, the adapter retries on a timer.

### Writes

`quicx` allows one write at a time per stream. The adapter queues per lane and writes in
pieces of at most 256 KiB. A write that stops partway goes on from there. It fails, and
closes the connection, when the connection made no progress for `send_timeout_ms`, checked
in steps of a tenth of it. Progress means that 16 KiB were accepted across all lanes since
the last progress, or that a piece was finished. A handler waiting at a send limit also
counts a DONE. Heartbeats never count. There is no limit for a whole message, unlike on
TLS. **[call]**

The default is 15 seconds on QUIC, and stays 5 on TLS. The receiver returns credit in
steps of `stream_window / 8` (128 KiB) for each lane, so a link must carry more than
`busy lanes * stream_window / 8` in that time: about 9 KB/s for one lane and 140 KB/s for
16. With 5 seconds, ordinary uplinks would miss that. The setting must also exceed the
link's queueing delay plus a round trip, because nothing is accepted while a lost packet
is sent again. The cost is that a peer that stops reading is noticed later.

### Closing

`quicx` discards undelivered data when a connection closes. A graceful close sends SYNC
and CLOSE, finishes its streams, and waits up to 1 second for the peer to close.
A receiver of CLOSE closes once it has handled the messages before it. The identity is
released before this wait, as reconnecting clients shouldn't be refused because of it.
**[call]**

When a session ends a healthy connection on purpose without a CLOSE, it does the same but
sends no frame, so the peer still sees `:transport_closed`, as on TLS. The peer then has no
reason to close first, so the sender waits until everything is acknowledged, for at most
the same second. This covers `{:stop, reason, state}` from any callback. A client that then
reconnects by itself starts only after the old session has ended. **[call]**

Failures such as an invalid frame, a heartbeat timeout or a crash close immediately, so a
hostile peer can't hold a place longer this way.

What remains differs from TLS, where the operating system delivers what was sent. Stopping
a client or server, `Client.disconnect/1`, `Client.reconnect/1` and kills close at once, so
on QUIC messages can be lost although `send` returned `:ok`. If the old session finished
first, it would outlive the client. A supervisor's restart or `reconnect/1` would then be
refused with `:duplicate_identity`, for good if the policy makes that permanent. The guides recommend ending with a `:close` action or `Server.disconnect/3`.

When the peer or a timeout closes the connection, `quicx` still returns the data that had
arrived. The adapter reports the loss once the session wants a frame and none can come any
more. `quicx` doesn't report every loss, for example when it is stopped itself, so the
adapter also checks each connection once a second. After a loss, a whole second in which a
frame was wanted and nothing arrived or was delivered ends the wait.

### Listener

NodeWire uses `Quicx.listen/2` and `Quicx.accept/2` with its own acceptor.
`Quicx.Listener` runs a task per connection, which doesn't fit sessions that are
supervised GenServers.

- `:max_handshakes` maps to `max_pending_handshakes`.
- At `:max_connections`, the worker answers on the control stream with REJECT
  `server_busy`, so clients see the same reason as on TLS.
- Failed handshakes emit `:connection_refused`. Clients that stall, or that `quicx`
  refuses at `max_pending_handshakes`, don't, as `quicx` doesn't report them.
- `listen` retries for up to 2 seconds while the port is taken, or while `quicx` reports
  `:closed` because it is restarting itself. A closed listener keeps its port until its
  connections have drained, so a restart would otherwise fail.
- If `quicx` loses the listener, the acceptor exits and the supervisor restarts the
  server's processes. With port 0 the new listener gets another port.

### Options

NodeWire owns `:alpn`, the stream limits, `:datagrams` (off), `:early_data` (off),
`:handshake_timeout`, `:max_pending_handshakes` and `:timeout`; passing one raises. It
also defaults `keep_alive_interval` to 10 seconds on clients. Otherwise QUIC's 30-second idle limit
would drop quiet connections that have heartbeats turned off. That idle limit also
notices a server that has vanished, replacing `:tcp_user_timeout_ms`.

## Telemetry

Existing events keep their names on both transports, including `:tls_connected`, since
QUIC uses TLS 1.3. All events gain `transport` metadata. `:message_received`,
`:socket_write` and `:send_accepted` gain `order`, the declared group, but never the key,
which may be sensitive. `:socket_write` measures
from handing over the message until the transport accepts it.

## Delivery order

Each step leaves `main` releasable. 0.2.0 is published after the third.

1. **Boundary.** Move `:ssl` behind the behaviour. No behavior change.
2. **Ordering API and pending sends.** `order:`, `key:`, lane limits and unfinished
   sends. Tested with an in-memory transport that can stall and reorder lanes.
3. **QUIC.** Begin with a small test of the `quicx` assumptions below, then lanes, the
   adapter and the guides.

Assumptions to test first, taken from reading `quicx` and not yet run:

- A stream whose receiver doesn't read leaves the others and the control stream flowing.
- `open_stream/3` with a zero timeout returns at once when no credit is available.
- The peer receives finished streams when the closer waits for it to close.

If one fails, fix it in `quicx` (same author) before working around it here.

## Testing

- **Shared suite:** the lifecycle, limits, recovery, reconnect and observability tests
  run against both transports. Tests specific to TCP or `:ssl` stay with TLS.
- **Lane scheduling:** property-style tests on the pure module, with random sends, keys,
  phase changes, delays and DONE timing. Check the ordering table, both ordering points,
  the lane cap, and that everything is eventually delivered.
- **Isolation:** while a 16 MiB `:files` message crosses a slow link, a small default
  message and heartbeats arrive well before it finishes. This is the reason QUIC exists
  here, so it must be an automated test.
- **Hostile peers:** too many lanes, oversized lengths, invalid lane numbers, a SYNC that
  can never be met (which must cost no more memory than the limits above), and lanes opened before authentication.
- **Compatibility:** 0.2.0 against the published 0.1.3 over TLS, both ways round.
- **Without `quicx`:** NodeWire compiles without warnings and TLS works.

## Documentation

New guides for choosing a transport and for ordering. Update the TLS, sending, lifecycle
and telemetry guides, the README's "messages arrive in order" line, and the changelog,
including the `handle_sent/3` change.

## Left to the builder

Module and callback names, record type numbers, how the acceptor is shared between
transports, and internal data structures. Numeric defaults marked as calls may be
adjusted if measurements justify it; record the reason.
