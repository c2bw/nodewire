# Ordering

Messages arrive in the order they were sent, unless you say otherwise. If a message
doesn't need to wait for the ones before it, declare that in the protocol. On QUIC, a
large transfer then doesn't hold up your other messages.

> #### Test on QUIC {: .warning}
>
> TLS delivers everything in order, so it won't reveal a message that wrongly opts out.
> Test on QUIC.

## Choosing an order

Here an agent uploads files while it also reports results and metrics:

```elixir
defmodule MyApp.Wire do
  use NodeWire.Protocol, id: "myapp.agent", version: 1, codec: :erlang_term

  message(:result, id: 1)
  message(:chunk, id: 2, order: :files)
  message(:file_done, id: 3, order: :files)
  message(:metric, id: 4, order: :none)
end
```

`:files` is a group name you choose. Any atom works, except `:default` and `nil`.

A key splits a group further. With the file's name as the key, each file is in order
and doesn't wait for the others:

```elixir
def upload(client, name, chunks) do
  for chunk <- chunks do
    :ok = NodeWire.Client.send(client, {:chunk, {name, chunk}}, key: name)
  end

  :ok = NodeWire.Client.send(client, {:file_done, name}, key: name)
end
```

A handler gives the key in its action, along with any `tag`:

```elixir
{:send, {:chunk, {name, chunk}}, key: name, tag: {:sent, name}}
```

| Declaration | Guarantee |
| --- | --- |
| No `order:` | Arrives in the order sent, among all such messages |
| `order: :files` | Ordered with other `:files` messages sent without a key |
| `order: :files` with a key | Ordered with `:files` messages that have the same key |
| `order: :none` | None |

Nothing is promised between two rows, or between two keys. `:file_done` is in the same
group and has the same key as its chunks, so it always arrives after them. Without its
`order:`, it could overtake them.

## Keys

- A key can be any term. `1` and `1.0` are different keys, and `nil` means no key.
- Keys stay on the sending side. They are never sent, logged or included in telemetry.
- Only messages with a named group take a key. For others, `send` returns
  `{:error, {:invalid_outbound, :key_not_supported}}`, on TLS too. In a handler's
  action, that mistake closes the connection.

The sender alone decides the order, so changing it doesn't need a new protocol version.
Check that the receiving handler can cope with it first.

## Phases

Some points keep their order whatever you declare, so that messages can't overtake a
[phase](handlers-and-phases.md#phases) change:

- Everything sent outside the ready phase is in order.
- Everything sent before the sender enters or leaves its ready phase arrives before
  anything sent afterwards.
- Messages with an `order:` wait until the receiver has been ready once, or until the
  sender leaves its ready phase or closes.
- Messages sent before a `:close` action or `NodeWire.Server.disconnect/3` arrive first,
  if they can within a second.

A stalled transfer therefore holds up ordinary messages only when the sender leaves its
ready phase or closes the connection.

## Many keys at once

On QUIC, each group and key being sent uses a *lane* of its own, and all `:none`
messages share up to four. The receiver allows 16 at a time, not counting the one for
messages without an `order:`. Change that on the receiving endpoint:

```elixir
limits: [max_lanes: 32]
```

You can use any number of keys. When more are busy than there are lanes, they take
turns. Each handover costs about a round trip, so avoid giving every small message a
key of its own; use `order: :none` for those. More lanes also need more
[memory](transports.md#memory).
