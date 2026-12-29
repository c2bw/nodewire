defmodule NodeWire.TestProtocol do
  use NodeWire.Protocol,
    id: "nodewire.test",
    version: 1,
    codec: :erlang_term,
    capabilities: ["jobs.v1"]

  message(:runtime_bundle, id: 1)
  message(:ready, id: 2)
  message(:command, id: 3)
  message(:progress, id: 4)
  message(:result, id: 5)
  message(:resource_sample, id: 6)
end

defmodule NodeWire.TestHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, Map.merge(%{tracked: [], identity: "node-01"}, args)}

  def handshake_data(_, s),
    do: {:ok, %{"node" => s.identity, "token" => Map.get(s, :token, "secret")}, s}

  def authenticate(%{"token" => "secret", "node" => node}, _, s) do
    if s[:auth_sleep], do: Process.sleep(s.auth_sleep)
    {:ok, node, s}
  end

  def authenticate(_, _, s), do: {:error, :denied, s}

  def handle_negotiated(%{role: :server}, s),
    do: {:noreply, s, [{:send, {:runtime_bundle, %{"digest" => "test"}}}]}

  def handle_negotiated(_, s), do: {:noreply, s}
  def validate_message(_, p, _, _), do: {:ok, p}

  def handle_message({:runtime_bundle, _}, conn, s) do
    send(s.test, {:bundle, conn})

    if s[:hold_ready],
      do: {:noreply, s},
      else: {:noreply, s, [{:send, {:ready, %{}}}, {:phase, :ready}]}
  end

  def handle_message({:ready, _}, conn, s) do
    send(s.test, {:ready, conn})
    {:noreply, s, [{:phase, :ready}]}
  end

  def handle_message({:command, job}, _, s),
    do: {:noreply, s, [{:send, {:progress, job}}, {:send, {:result, job}}]}

  def handle_message({name, job}, conn, s) do
    send(s.test, {name, job, s.tracked, conn})
    {:noreply, s}
  end

  def handle_sent(tag, _, s) do
    if tag == :crash, do: raise("secret exception")
    {:noreply, %{s | tracked: [tag | s.tracked]}}
  end

  def handle_info({:echo, msg}, conn, s) do
    send(s.test, {:echoed, msg, conn.id})
    {:noreply, s}
  end
end

defmodule NodeWire.TestProtocolV2 do
  use NodeWire.Protocol,
    id: "nodewire.test",
    version: 2,
    codec: :json,
    capabilities: ["jobs.v1", "metrics.v1"]

  message(:runtime_bundle, id: 1)
  message(:ready, id: 2)
  message(:command, id: 3)
  message(:progress, id: 4)
  message(:result, id: 5)
  message(:resource_sample, id: 6)
end

defmodule NodeWire.OrderedProtocol do
  use NodeWire.Protocol, id: "nodewire.ordered", version: 1, codec: :erlang_term

  message(:job, id: 1)
  message(:chunk, id: 2, order: :files)
  message(:metric, id: 3, order: :none)
end
