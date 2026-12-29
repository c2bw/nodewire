defmodule NodeWire.ProtocolOptionsTest do
  use ExUnit.Case, async: true
  alias NodeWire.{ApiHandler, ApiProtocol, Config, Protocol}

  defp compile(messages, version \\ 1) do
    name = "NodeWire.Generated#{System.unique_integer([:positive])}"

    [{module, _} | _] =
      Code.compile_string("""
      defmodule #{name} do
        use NodeWire.Protocol, id: "generated", version: #{version}, codec: :json
        #{messages}
      end
      """)

    module
  end

  defp config(role, extra) do
    transport = if role == :server, do: [port: 0], else: [host: "localhost", port: 1]

    [protocols: [ApiProtocol], handler: ApiHandler, transport: {:tls, transport}]
    |> Keyword.merge(extra)
    |> Config.build(role)
  end

  test "phases follow from the directions" do
    server = config(:server, [])
    client = config(:client, [])
    assert {server.initial, server.ready} == {:ready, :ready}
    assert %{ready: %{incoming: incoming, outgoing: outgoing, next: []}} = server.phases
    assert Enum.sort(incoming) == [:lookup, :note, :result]
    assert Enum.sort(outgoing) == [:chunk, :found, :job, :note]
    assert %{ready: %{incoming: ^outgoing, outgoing: ^incoming}} = client.phases
  end

  test "without phases, every message needs a direction" do
    error = ~r/without :phases.*missing for: \[:b\]/
    protocol = compile("message :a, id: 1, from: :client\nmessage :b, id: 2")
    assert_raise ArgumentError, error, fn -> config(:server, protocols: [protocol]) end
  end

  test "phases can't contradict a direction" do
    phases = [
      initial: :ready,
      ready: :ready,
      states: %{ready: %{incoming: [:job], outgoing: [], next: []}}
    ]

    assert_raise ArgumentError, ~r/:job can't be sent by the client/, fn ->
      config(:server, phases: phases)
    end

    assert config(:client, phases: phases).phases.ready.incoming == [:job]
  end

  test "versions may add messages, but not turn them around" do
    one = compile("message :job, id: 1, from: :server")
    two = compile("message :job, id: 1, from: :server\nmessage :extra, id: 2, from: :server", 2)
    turned = compile("message :job, id: 1, from: :client", 2)

    outgoing = config(:server, protocols: [one, two]).phases.ready.outgoing
    assert Enum.sort(outgoing) == [:extra, :job]

    for role <- [:server, :client] do
      assert_raise ArgumentError, ~r/:job can't be sent by/, fn ->
        config(role, protocols: [one, turned])
      end
    end
  end

  test "invalid declarations don't compile" do
    for {messages, error} <- [
          {"message :a, id: 1, from: :agent", ~r/needs from:/},
          {"message :a, id: 1, reply: :b", ~r/undeclared reply/},
          {"message :a, id: 1, from: :server, reply: :b\nmessage :b, id: 2, from: :server",
           ~r/same side/},
          {"message :a, id: 1, form: :server", ~r/unknown options/}
        ] do
      assert_raise ArgumentError, error, fn -> compile(messages) end
    end
  end

  test "validation takes local, remote and anonymous functions" do
    module =
      compile("""
      message :a, id: 1, validate: &check/1
      message :b, id: 2, validate: &NodeWire.ApiProtocol.text/1
      message :c, id: 3, validate: fn x -> if x > 1, do: {:ok, x}, else: {:error, :small} end
      message :d, id: 4
      message :e, id: 5, validate: fn _ -> :nonsense end
      message :f, id: 6, validate: fn _ -> throw(:x) end
      def check(1), do: {:ok, :one}
      """)

    assert Protocol.validate(module, :a, 1) == {:ok, :one}
    # No clause matches.
    assert Protocol.validate(module, :a, 2) == {:error, :invalid_payload}
    assert {:ok, %{"ok" => true}} = Protocol.validate(module, :b, %{"text" => "x"})
    assert Protocol.validate(module, :c, 1) == {:error, :small}
    assert Protocol.validate(module, :d, 1) == :none
    assert Protocol.validate(module, :e, 1) == {:error, :invalid_callback_return}
    assert Protocol.validate(module, :f, 1) == {:error, :invalid_payload}
  end
end
