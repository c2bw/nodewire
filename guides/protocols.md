# Protocols and validation

A protocol lists the messages the server and its agents can exchange. Compile the
same module into both applications:

```elixir
defmodule MyApp.Wire do
  use NodeWire.Protocol,
    id: "myapp.agent",
    version: 1,
    codec: :json,
    capabilities: ["jobs.v1"]

  message(:job, id: 1, from: :server, reply: :result, validate: &MyApp.Jobs.validate/1)
  message(:result, id: 2, from: :client, validate: &MyApp.Jobs.validate_result/1)
  message(:log, id: 3, from: :client, validate: &MyApp.Logs.validate/1)
end
```

Only `:id` is required. The other options describe how the message is used:

- `from:` is the side that sends it: `:server`, `:client` or `:both`. The other side then
  can't. If every message has it, you don't need to list [phases](handlers-and-phases.md#phases).
- `validate:` is a function that [checks the payload](#validating-messages).
- `reply:` is the message that answers this one, for
  [asking and waiting](sending-messages.md#asking-for-a-reply).

See `NodeWire.Protocol` for the naming rules and limits, and [Ordering](ordering.md) for
messages that needn't arrive in order.

## Changing a protocol

Treat a released protocol as fixed. For an incompatible change, add a module with
the same `id` and a higher `version`, and list both while you upgrade:

```elixir
protocols: [MyApp.WireV1, MyApp.WireV2]
```

The two sides use the highest version they both list, provided its codec matches.
Each side can list up to eight versions, and every message named in your phases must
exist in all of them. Without phases, a version may lack some messages. Sending one on such a
connection gives `{:error, {:invalid_outbound, error}}`, so check the version first. A
message can't change its `from:` between versions; give the new one another name.

You can add `from:`, `validate:` and `reply:` to a released version. They don't change what
is sent, but make sure they match what the other side already does.

To upgrade without downtime, first deploy both versions everywhere, then remove the
old one once nothing uses it. `conn.protocol_version` tells a handler which version a
connection is using.

## Requiring capabilities

Capabilities are labels for optional features. Both sides advertise theirs, and
the connection keeps the ones they share, available as `conn.capabilities`. To
refuse peers without a feature:

```elixir
handshake: [required_capabilities: ["jobs.v1"]]
```

## Choosing a codec

**`:json`** suits plain data.

- `nil` is sent as `null` and arrives as `nil`.
- Map keys always arrive as strings. Other atoms, except `true` and `false`, are
  sent as strings too.
- Nesting is limited to 8 levels, and each list or map to 1,024 entries. Keys must
  stay unique once converted to strings.

**`:erlang_term`** preserves Elixir types such as atoms and tuples.

- Atoms the receiver doesn't already know are rejected, so make sure the modules
  that use them are loaded.
- Compressed terms are rejected.
- A payload can contain any type, including functions. Validate accordingly.

## Validating messages

Decoding only proves that a payload is well formed. Say what a valid one looks like with a
function in the protocol, so that both sides agree:

```elixir
message(:job, id: 1, validate: &MyApp.Jobs.validate/1)
```

```elixir
def validate(%{"id" => id} = job) when is_integer(id), do: {:ok, job}
def validate(_), do: {:error, :invalid_job}
```

The payload is as it arrives, so with `:json` its keys are strings. Match the exact shape you
expect and bound its size. The value you return is what the receiving handler gets.

- **On arrival**, an `{:error, reason}`, an exception or no matching clause closes the
  connection.
- **Before sending**, the same function runs, and the sender gets
  `{:error, {:invalid_outbound, error}}`. The connection stays open, unless the message was a
  handler's action. The original payload is sent, not the function's result.

The function can also be one in the protocol module itself, such as `&job/1`.

For checks that depend on the connection or the handler's state, use the handler's
`validate_message/4`. It runs on arrival, after the protocol's function:

```elixir
def validate_message(:job, job, _conn, state) do
  if job["id"] > state.last_id, do: {:ok, job}, else: {:error, :old_job}
end

def validate_message(_, payload, _conn, _state), do: {:ok, payload}
```

Without it, messages that have a `validate:` function are accepted, and **all others are
rejected**. `validate_outgoing/4` can check or change messages before they are sent.

## Wire format

You only need this to write a peer in another language or to debug traffic. It covers
TLS; QUIC carries the same frames, but wraps and spreads them over streams in a way that
isn't documented. Each frame has a 4-byte big-endian length, followed by:

| Bytes | Value |
| --- | --- |
| 2 | `"NW"` |
| 1 | Envelope version, `1` |
| 1 | Kind: `1` for control, `2` for application, `3` to `5` for calls |
| 2 | Message ID |
| 2 | Reserved, zero |
| rest | Payload |

Control messages (HELLO, ACCEPT, REJECT and CLOSE) are always JSON, whichever codec
the application uses. A heartbeat has no payload: `4E57010100040000`. Control
messages never reach your handlers.

[Calls](sending-messages.md#asking-for-a-reply) are used only if both sides offer the
capability `nodewire.calls.v1`, which NodeWire adds to protocols that have a `reply:`. In
their frames, an 8-byte big-endian number comes before the payload. A call has kind `3` and
the ID of its message. Its caller chooses the number, different for each of its calls on the
connection. The answer has kind `4`, the ID of the reply message and the same number. A peer
that can't answer sends kind `5` with ID `1`, the same number and no payload.
