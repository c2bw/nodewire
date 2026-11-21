defmodule NodeWire.TestTLS do
  def server_options,
    do: [certfile: ~c"test/fixtures/server.pem", keyfile: ~c"test/fixtures/server.key"]

  def client_options, do: [verify: :verify_peer, cacertfile: ~c"test/fixtures/ca.pem"]

  def phases(:server),
    do: [
      initial: :initializing,
      ready: :ready,
      states: %{
        initializing: %{incoming: [:ready], outgoing: [:runtime_bundle], next: [:ready]},
        ready: %{incoming: [:progress, :result, :resource_sample], outgoing: [:command], next: []}
      }
    ]

  def phases(:client),
    do: [
      initial: :initializing,
      ready: :ready,
      states: %{
        initializing: %{incoming: [:runtime_bundle], outgoing: [:ready], next: [:ready]},
        ready: %{incoming: [:command], outgoing: [:progress, :result, :resource_sample], next: []}
      }
    ]

  def server_opts(test, extra \\ []),
    do:
      Keyword.merge(
        [
          protocols: [NodeWire.TestProtocol],
          handler: NodeWire.TestHandler,
          handler_args: %{test: test},
          transport: {:tls, [port: 0, options: server_options()]},
          phases: phases(:server),
          lifecycle_observer: test
        ],
        extra
      )

  def client_opts(test, port, extra \\ []),
    do:
      Keyword.merge(
        [
          protocols: [NodeWire.TestProtocol],
          handler: NodeWire.TestHandler,
          handler_args: %{test: test},
          transport: {:tls, [host: "localhost", port: port, options: client_options()]},
          phases: phases(:client),
          reconnect: [enabled: false]
        ],
        extra
      )
end
