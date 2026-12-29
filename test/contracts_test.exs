defmodule NodeWire.ContractsTest do
  use ExUnit.Case, async: true
  alias NodeWire.{Control, Negotiation, TestProtocol, Wire}

  test "golden heartbeat and application frames" do
    assert Control.encode(:heartbeat, nil) == Base.decode16!("4E57010100040000")
    assert {:ok, :heartbeat, nil} = Control.decode(Control.encode(:heartbeat, nil))

    assert {:ok, <<"NW", 1, 2, 0, 3, 0, 0, _::binary>> = frame} =
             TestProtocol.encode({:command, %{"id" => 1}})

    assert TestProtocol.decode(frame) == {:ok, {:command, %{"id" => 1}}}

    for f <- [
          <<>>,
          <<"NS", 1, 1, 0, 4, 0, 0>>,
          <<"NW", 2, 1, 0, 4, 0, 0>>,
          <<"NW", 1, 3, 0, 4, 0, 0>>,
          <<"NW", 1, 1, 0, 0, 0, 0>>,
          <<"NW", 1, 1, 0, 6, 0, 0>>,
          <<"NW", 1, 1, 0, 4, 0, 1>>
        ] do
      assert {:error, _} = Wire.decode(f)
    end

    assert {:error, _} = Wire.decode(Control.encode(:heartbeat, nil), 7)
  end

  test "strict JSON rejects escaped duplicates, trailing data, depth, invalid utf8" do
    for json <- [
          ~S({"a":1,"\u0061":2}),
          ~S({"a":{"b":1,"b":2}}),
          "{} {}",
          <<255>>,
          String.duplicate("[", 10) <> "0" <> String.duplicate("]", 10)
        ] do
      assert {:error, _} = NodeWire.JSON.decode(json)
    end

    assert {:ok, %{"a" => [%{"b" => true}]}} = NodeWire.JSON.decode(~s({"a":[{"b":true}]}))
  end

  test "JSON maps nil to null in both directions at any depth" do
    value = %{"a" => nil, "list" => [nil, %{"b" => nil}], "text" => "nil"}
    assert {:ok, data} = NodeWire.Codec.encode(:json, value)
    assert {:ok, ^value} = NodeWire.Codec.decode(:json, data)

    assert NodeWire.Codec.encode(:json, nil) == {:ok, "null"}
    assert NodeWire.Codec.encode(:json, :null) == {:ok, "null"}
    assert NodeWire.Codec.decode(:json, "null") == {:ok, nil}

    assert NodeWire.Codec.encode(:json, [true, false, :other]) ==
             {:ok, ~s([true,false,"other"])}
  end

  test "control schema and negotiation roundtrip" do
    hello = Negotiation.hello([TestProtocol], ["jobs.v1"], %{"token" => "secret"})
    assert {:ok, :hello, ^hello} = Control.decode(Control.encode(:hello, hello))
    assert {:ok, {TestProtocol, ["jobs.v1"]}} = Negotiation.select([TestProtocol], hello, [])

    assert {:error, :missing_capabilities} =
             Negotiation.select([TestProtocol], hello, ["missing"])

    assert {:error, :incompatible_protocol} =
             Negotiation.select([TestProtocol], %{hello | "protocol" => "other"}, [])

    refute Control.valid?(:hello, Map.put(hello, "extra", true))
    refute Control.valid?(:hello, Map.put(hello, "offers", hello["offers"] ++ hello["offers"]))
    refute Control.valid?(:hello, Map.put(hello, "credentials", %{"nested" => %{}}))
  end

  test "ETF safe decode, expansion, trailing bytes and unknown message IDs" do
    for data <- [
          <<>>,
          <<131, 100, 0, 18, "never_existing_foo">>,
          :erlang.term_to_binary(%{}) <> "x",
          :erlang.term_to_binary(String.duplicate("a", 1000), compressed: 9)
        ] do
      assert {:error, _} = NodeWire.Codec.decode(:erlang_term, data)
    end

    assert {:error, _} = TestProtocol.decode(Wire.encode(2, 65000, "invalid"))
    assert NodeWire.Codec.decode(:json, ~s({"a":1})) == {:ok, %{"a" => 1}}
  end

  test "compile time DSL checks" do
    for opts <- [
          "id: \"bad family\", version: 1, codec: :json",
          "id: \"valid\", version: 0, codec: :json",
          "id: \"valid\", version: 1, codec: :unknown"
        ] do
      assert_raise ArgumentError, fn ->
        Code.compile_string(
          "defmodule Invalid#{System.unique_integer([:positive])} do\n use NodeWire.Protocol, #{opts}\n message :a, id: 1\nend"
        )
      end
    end
  end

  test "order: :default and non-atoms fail to compile" do
    for order <- [":default", "nil", "\"files\""] do
      assert_raise ArgumentError, "invalid NodeWire protocol declaration", fn ->
        Code.compile_string(
          "defmodule Invalid#{System.unique_integer([:positive])} do\n use NodeWire.Protocol, id: \"valid\", version: 1, codec: :json\n message :a, id: 1, order: #{order}\nend"
        )
      end
    end
  end

  test "error and supervised configuration inspection omit credential data" do
    token = "sensitive_bearer_for_inspection_test"
    error = %NodeWire.Error{stage: :authentication, code: %{token: token}}
    refute inspect(error) =~ token
    refute Exception.message(error) =~ token

    spec =
      NodeWire.Client.child_spec(
        NodeWire.TestTLS.client_opts(self(), 5000, handler_args: %{token: token})
      )

    refute inspect(spec) =~ token
  end

  test "identifiers reject trailing line breaks and deadlines cannot be disabled" do
    refute NodeWire.Protocol.identifier?("protocol\n", 128)
    refute NodeWire.Protocol.capabilities?(["jobs.v1\n"])

    assert_raise ArgumentError, fn ->
      NodeWire.Config.build(
        NodeWire.TestTLS.server_opts(self(), readiness_timeout_ms: nil),
        :server
      )
    end
  end

  test "selection is highest mutually offered version with exact codec and capability constraints" do
    modules = [NodeWire.TestProtocol, NodeWire.TestProtocolV2]
    hello = Negotiation.hello(modules, ["jobs.v1"], %{})

    assert {:ok, {NodeWire.TestProtocolV2, ["jobs.v1", "metrics.v1"]}} =
             Negotiation.select(modules, hello, [])

    [v2, v1] = hello["offers"]
    altered = %{hello | "offers" => [Map.put(v2, "codec", "erlang-term.v1"), v1]}
    assert {:ok, {NodeWire.TestProtocol, ["jobs.v1"]}} = Negotiation.select(modules, altered, [])
    assert {:error, :missing_capabilities} = Negotiation.select(modules, altered, ["metrics.v1"])

    accepted =
      Map.merge(Negotiation.offer(NodeWire.TestProtocol), %{
        "protocol" => "nodewire.test",
        "identity" => "n",
        "capabilities" => ["unknown"]
      })

    assert {:error, :incompatible_protocol} = Negotiation.accept(modules, accepted, [])
    assert {:ok, frame} = NodeWire.TestProtocolV2.encode({:command, %{"a" => 1}})
    assert {:ok, {:command, %{"a" => 1}}} = NodeWire.TestProtocolV2.decode(frame)
  end
end
