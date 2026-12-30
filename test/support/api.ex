defmodule NodeWire.ApiProtocol do
  use NodeWire.Protocol, id: "nodewire.api", version: 1, codec: :json, capabilities: ["jobs.v1"]

  message(:job, id: 1, from: :server, reply: :result, validate: &text/1)
  message(:result, id: 2, from: :client, validate: &text/1)
  message(:note, id: 3, from: :both)
  message(:lookup, id: 4, from: :client, reply: :found)
  message(:found, id: 5, from: :server)
  message(:chunk, id: 6, from: :server, reply: :result, order: :files)

  # Adds a field, so that tests see that this ran.
  def text(%{"text" => text}) when is_binary(text), do: {:ok, %{"text" => text, "ok" => true}}
  def text(%{"text" => _}), do: {:error, :bad_text}
end

defmodule NodeWire.ApiHandler do
  use NodeWire.Handler

  def init(args), do: {:ok, Map.merge(%{identity: "agent"}, args)}
  def handshake_data(_, s), do: {:ok, %{"id" => s.identity}, s}
  def authenticate(%{"id" => id}, _, s), do: {:ok, id, s, metadata: %{group: "a"}}

  # Leaves the others to the protocol.
  def validate_message(name, payload, _, _) when name in [:note, :lookup, :found, :chunk],
    do: {:ok, payload}

  def validate_message(_, _, _, _), do: {:error, :unvalidated_message}

  def handle_call({_, %{"text" => "later"}}, from, _, s) do
    send(s.test, {:open, from})
    {:noreply, s}
  end

  def handle_call({_, %{"text" => "crash"}}, _, _, _), do: raise("crash")
  def handle_call({_, %{"text" => "stop"}}, _, _, s), do: {:stop, :done, s}
  def handle_call({_, %{"text" => "bad"}}, _, _, s), do: {:reply, %{"text" => 1}, s}

  def handle_call({_, %{"text" => "note"}}, _, _, s),
    do: {:reply, %{"text" => "NOTE"}, s, [{:send, {:note, 1}}]}

  def handle_call({:lookup, key}, _, _, s), do: {:reply, %{"value" => key}, s}

  def handle_call({name, payload}, _, _, s) do
    send(s.test, {:called, name, payload})
    {:reply, %{"text" => String.upcase(payload["text"])}, s}
  end

  def handle_message({:note, %{"meta" => value}}, _, s),
    do: {:noreply, s, [{:put_metadata, %{note: value}}]}

  def handle_message(message, conn, s) do
    send(s.test, {:message, conn.role, message})
    {:noreply, s}
  end
end

defmodule NodeWire.NoCallHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{"id" => "agent"}, s}
  def authenticate(%{"id" => id}, _, s), do: {:ok, id, s}
  def handle_message(_, _, s), do: {:noreply, s}
end
