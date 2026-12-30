# Testing

The `:local` transport connects a client and a server inside one Erlang node, without
certificates or ports. Everything above it is the real thing: authentication, negotiation,
phases, validation and your handlers.

Give both sides the same name instead of a host and port:

```elixir
defmodule MyApp.AgentTest do
  use ExUnit.Case, async: true

  setup context do
    # Different for each test, so that they can run at the same time
    transport = {:local, name: context.test}

    server =
      start_supervised!(
        {NodeWire.Server,
         protocols: [MyApp.Wire],
         handler: MyApp.ServerHandler,
         handler_args: "test-token",
         transport: transport}
      )

    {:ok, []} = NodeWire.Server.subscribe(server)

    start_supervised!(
      {NodeWire.Client,
       protocols: [MyApp.Wire],
       handler: MyApp.AgentHandler,
       handler_args: %{"node" => "agent-01", "token" => "test-token"},
       transport: transport}
    )

    assert_receive {:nodewire, :ready, %{identity: "agent-01"}, _}, 1_000
    %{server: server}
  end

  test "it answers in capitals", %{server: server} do
    assert NodeWire.Server.call(server, "agent-01", {:job, %{"text" => "hello"}}) ==
             {:ok, %{"text" => "HELLO"}}
  end
end
```

`subscribe` tells the test when the server can send. The client becomes ready at about the
same time, not always before. If the test sends from the client first, wait until
`NodeWire.Client.status/1` shows a connection in its ready phase.

## What it doesn't cover

- `:local` delivers everything in order, as TLS does. Mistakes in
  [`order:`](ordering.md) only show on QUIC.
- There is no network, so nothing is slow, lost or refused by a certificate check. Slow links
  and the timeouts for them need TLS or QUIC.
- `peer` is `nil`, and `NodeWire.Server.port/1` returns `nil`.

For a few tests over a real connection, create certificates with
`NodeWire.Certs.generate!/2`, let the server choose a free port with `port: 0`, and look it up
with `NodeWire.Server.port/1`.

## Outside tests

`:local` also works between applications on one node, for example to run an agent inside the
server. Processes on the node can read each other's memory, so it doesn't encrypt anything.
Don't use it to separate things that shouldn't trust each other.
It has no flow control either: if one side sends faster than the other handles, the messages
wait in memory.
