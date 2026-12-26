defmodule NodeWire.MessageSizeTest do
  use ExUnit.Case
  alias NodeWire.{Client, Codec, Server, TestProtocolV2, TestTLS}

  defp json_pair(extra \\ []) do
    opts = [protocols: [TestProtocolV2]] ++ extra
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts)})
    client = start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts)})
    assert_receive {:nodewire, :ready, _, nil}, 2000
    {server, client}
  end

  defp nested(depth), do: Enum.reduce(1..depth, 1, fn _, inner -> [inner] end)
  defp object(size), do: Map.new(1..size, &{"k#{&1}", &1})

  test "JSON messages above 16 MiB arrive when the configured limits allow them" do
    limits = [max_packet_bytes: 20_000_000, max_pending_bytes: 20_000_000]
    {_server, client} = json_pair(limits: limits)
    payload = String.duplicate("a", 17_000_000)

    assert :ok = Client.send(client, {:resource_sample, payload}, timeout_ms: 20_000)
    assert_receive {:resource_sample, ^payload, _, _}, 10_000
  end

  test "protocol decode does not impose a packet limit" do
    payload = String.duplicate("a", 17_000_000)
    assert {:ok, frame} = TestProtocolV2.encode({:result, payload})
    assert {:ok, {:result, ^payload}} = TestProtocolV2.decode(frame)
  end

  test "JSON the receiver would reject fails before sending and keeps the connection" do
    {_server, client} = json_pair()
    before = Client.status(client).connection

    assert {:error, {:invalid_outbound, %NodeWire.Error{stage: :encode, code: :invalid_payload}}} =
             Client.send(client, {:resource_sample, List.duplicate(1, 1025)})

    assert :ok = Client.send(client, {:resource_sample, "still connected"})
    assert_receive {:resource_sample, "still connected", _, _}, 1000
    assert Client.status(client).connection.id == before.id
  end

  test "JSON encoding accepts exactly what decoding accepts" do
    for value <- [List.duplicate(1, 1024), object(1024), nested(8), %{a: [%{1 => "x"}]}] do
      assert {:ok, data} = Codec.encode(:json, value)
      assert {:ok, _} = Codec.decode(:json, data)
    end

    for value <- [
          List.duplicate(1, 1025),
          object(1025),
          nested(9),
          %{"rows" => [List.duplicate(1, 1025)]},
          %{:a => 1, "a" => 2}
        ] do
      assert {:error, :invalid_payload} = Codec.encode(:json, value)
    end
  end
end
