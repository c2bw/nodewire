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

  message(:job, id: 1)
  message(:result, id: 2)
end
```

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
exist in all of them.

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

Decoding only proves that a payload is well formed. Each handler must also accept
it in `validate_message/4`; the default rejects everything:

```elixir
def validate_message(:job, %{"id" => id} = job, _conn, _state)
    when is_integer(id),
    do: {:ok, job}

def validate_message(_, _, _, _), do: {:error, :invalid_job}
```

Match the exact shape you expect and bound its size. The value you return is what
`handle_message/3` receives. Rejecting a message closes the connection.

Use `validate_outgoing/4` to check or transform messages before they are sent.

## Wire format

You only need this to write a peer in another language or to debug traffic. It covers
TLS; QUIC carries the same frames, but wraps and spreads them over streams in a way that
isn't documented yet. Each frame has a 4-byte big-endian length, followed by:

| Bytes | Value |
| --- | --- |
| 2 | `"NW"` |
| 1 | Envelope version, `1` |
| 1 | Kind: `1` for control, `2` for application |
| 2 | Message ID |
| 2 | Reserved, zero |
| rest | Payload |

Control messages (HELLO, ACCEPT, REJECT and CLOSE) are always JSON, whichever codec
the application uses. A heartbeat has no payload: `4E57010100040000`. Control
messages never reach your handlers.
