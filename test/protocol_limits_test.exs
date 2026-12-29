defmodule NodeWire.ProtocolLimitsTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Server, TestTLS}

  for version <- 1..9 do
    defmodule Module.concat(__MODULE__, "Version#{version}") do
      use NodeWire.Protocol,
        id: "nodewire.limits",
        version: version,
        codec: :json,
        capabilities: ["jobs.v1"]

      message(:runtime_bundle, id: 1)
      message(:ready, id: 2)
      message(:command, id: 3)
      message(:progress, id: 4)
      message(:result, id: 5)
      message(:resource_sample, id: 6)
    end
  end

  defp protocols(count),
    do: for(version <- 1..count, do: Module.concat(__MODULE__, "Version#{version}"))

  test "eight protocol versions negotiate over TLS and exchange messages" do
    modules = protocols(8)
    server = start_supervised!({Server, TestTLS.server_opts(self(), protocols: modules)})

    client =
      start_supervised!(
        {Client, TestTLS.client_opts(self(), Server.port(server), protocols: modules)}
      )

    assert_receive {:bundle, %{protocol_version: 8}}, 2000
    assert_receive {:nodewire, :ready, %{protocol_version: 8}, nil}, 2000
    assert Client.status(client).connection.protocol_version == 8
    assert :ok = Server.send(server, "node-01", {:command, %{"job" => 1}})
    assert_receive {:result, %{"job" => 1}, [], %{protocol_version: 8}}, 1000
  end

  test "client rejects nine versions before starting a connection" do
    assert_raise ArgumentError, "protocols must contain at most 8 versions", fn ->
      Client.start_link(TestTLS.client_opts(self(), 1, protocols: protocols(9)))
    end
  end

  test "server rejects nine versions before opening a listener" do
    assert_raise ArgumentError, "protocols must contain at most 8 versions", fn ->
      Server.start_link(TestTLS.server_opts(self(), protocols: protocols(9)))
    end
  end
end
