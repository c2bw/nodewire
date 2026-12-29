# Checks that NodeWire works without the optional quicx dependency. It installs this
# checkout in a directory of its own, so the checkout's deps and build aren't used.
repo = Path.expand("../..", __DIR__)
install = Path.join(System.tmp_dir!(), "nodewire-no-quicx-#{System.pid()}")

for name <- ~w(MIX_ENV MIX_EXS MIX_DEPS_PATH MIX_BUILD_PATH MIX_BUILD_ROOT),
    do: System.delete_env(name)

System.put_env("MIX_INSTALL_DIR", install)
System.at_exit(fn _ -> File.rm_rf!(install) end)
Mix.install([{:node_wire, path: repo}])
Logger.configure(level: :warning)

defmodule NoQuicx.Wire do
  use NodeWire.Protocol, id: "nodewire.noquicx", version: 1, codec: :json
  message(:job, id: 1)
end

defmodule NoQuicx.Handler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def authenticate(_, _, s), do: {:ok, "agent", s}
  def handle_message(_, _, s), do: {:noreply, s}
end

check = fn condition, what -> condition || raise "failed: #{what}" end

check.(not Code.ensure_loaded?(Quicx), "Quicx is not loadable")

check.(
  String.starts_with?(to_string(:code.which(NodeWire)), Path.expand(install)),
  "NodeWire was built in the install directory"
)

fixture = &String.to_charlist(Path.join([repo, "test/fixtures", &1]))

options = fn transport ->
  [
    protocols: [NoQuicx.Wire],
    handler: NoQuicx.Handler,
    phases: [
      initial: :ready,
      ready: :ready,
      states: %{ready: %{incoming: [:job], outgoing: [:job], next: []}}
    ],
    transport: transport
  ]
end

server_tls = [certfile: fixture.("server.pem"), keyfile: fixture.("server.key")]

{:ok, server} =
  NodeWire.Server.start_link(
    options.({:tls, port: 0, options: server_tls}) ++ [lifecycle_observer: self()]
  )

client_tls = [cacertfile: fixture.("ca.pem")]
port = NodeWire.Server.port(server)

{:ok, _} =
  NodeWire.Client.start_link(options.({:tls, host: "localhost", port: port, options: client_tls}))

receive do
  {:nodewire, :ready, _, _} -> :ok
after
  10_000 -> raise "failed: the TLS pair did not become ready"
end

message = ~s(the :quic transport needs {:quicx, "~> 0.1.3"} in your dependencies)

for start <- [&NodeWire.Server.start_link/1, &NodeWire.Client.start_link/1] do
  try do
    start.(options.({:quic, host: "localhost", port: port}))
    raise "failed: {:quic, _} was accepted"
  rescue
    error in ArgumentError -> check.(error.message == message, "the :quic error message")
  end
end

IO.puts("no quicx ok")
