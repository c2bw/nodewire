defmodule NodeWire.TestTransport do
  @moduledoc false
  @behaviour NodeWire.Transport

  # An in-memory transport with lanes that tests can stall. The owner of a connection is
  # its session, and the controls below are messages that the session passes back here.

  defmodule Wire do
    @moduledoc false
    use GenServer

    # Carries items between the two sides of a connection, in order. A listener is a wire
    # with only a server side, whose items are new connections.
    def start(owners), do: GenServer.start(__MODULE__, owners)
    def put(wire, side, item), do: GenServer.cast(wire, {:put, side, item})
    def next(wire, side), do: GenServer.cast(wire, {:next, side})
    def close(wire, side), do: GenServer.cast(wire, {:close, side})
    def own(wire, side, pid), do: GenServer.call(wire, {:own, side, pid})

    def recv(wire, side, timeout) do
      GenServer.call(wire, {:recv, side}, timeout)
    catch
      :exit, {:timeout, _} -> {:error, :timeout}
      :exit, _ -> {:error, :closed}
    end

    def init(owners), do: {:ok, Map.new(owners, fn {side, pid} -> {side, side(pid)} end)}

    defp side(pid), do: %{owner: pid, monitor: Process.monitor(pid), items: [], reader: nil}

    def handle_call({:recv, side}, from, s), do: {:noreply, read(s, side, from)}

    def handle_call({:own, side, pid}, _, s) do
      Process.demonitor(s[side].monitor, [:flush])
      {:reply, :ok, update_in(s[side], &%{&1 | owner: pid, monitor: Process.monitor(pid)})}
    end

    def handle_cast({:next, side}, s), do: {:noreply, read(s, side, :owner)}
    def handle_cast({:put, side, item}, s), do: {:noreply, put_item(s, side, {:ok, item})}
    def handle_cast({:close, side}, s), do: remove(s, side)

    def handle_info({:DOWN, monitor, _, _, _}, s) do
      {side, _} = Enum.find(s, fn {_, %{monitor: m}} -> m == monitor end)
      remove(s, side)
    end

    defp remove(s, side) do
      {%{monitor: monitor}, rest} = Map.pop!(s, side)
      Process.demonitor(monitor, [:flush])

      if rest == %{},
        do: {:stop, :normal, rest},
        else: {:noreply, put_item(rest, hd(Map.keys(rest)), {:error, :closed})}
    end

    defp put_item(s, side, _) when not is_map_key(s, side), do: s

    defp put_item(s, side, item),
      do: s |> update_in([side, :items], &(&1 ++ [item])) |> pass(side)

    defp read(s, side, reader), do: s |> put_in([side, :reader], reader) |> pass(side)

    defp pass(s, side) do
      case s[side] do
        %{items: [item | items], reader: reader} = state when reader != nil ->
          if reader == :owner,
            do: send(state.owner, {NodeWire.TestTransport, self(), item}),
            else: GenServer.reply(reader, item)

          %{s | side => %{state | items: items, reader: nil}}

        _ ->
          s
      end
    end
  end

  # Messages sent on a stalled lane are queued until it is resumed.
  def stall(owner, lane), do: control(owner, {:stall, lane})
  def resume(owner, lane), do: control(owner, {:resume, lane})
  # Fails the lane's oldest write, reporting `before` ahead of it in the same event list.
  def fail(owner, lane, before \\ []), do: control(owner, {:fail, lane, before})
  # Reports the given events, as if the network had caused them.
  def report(owner, events), do: control(owner, {:report, events})
  def queued(owner, lane), do: length(refs(owner, lane))
  def refs(owner, lane), do: control(owner, {:refs, lane})
  def calls(owner), do: control(owner, :calls)

  # Queues a control without waiting for it. {:late, events} reports events, but if the
  # session is in await/1 they go behind its mailbox, like a heartbeat that QUIC holds.
  def post(owner, request),
    do: send(owner, {__MODULE__, :control, {self(), make_ref()}, request})

  defp control(owner, request) do
    ref = Process.monitor(owner)
    send(owner, {__MODULE__, :control, {self(), ref}, request})

    receive do
      {^ref, reply} ->
        Process.demonitor(ref, [:flush])
        reply

      {:DOWN, ^ref, _, _, reason} ->
        exit(reason)
    after
      5000 -> exit(:timeout)
    end
  end

  @impl true
  def needs_finish?, do: false

  @impl true
  def reload_certs(_, _), do: :ok

  @impl true
  def multi_lane?, do: true

  @impl true
  def validate!(opts, _), do: opts

  @impl true
  def listen(c) do
    port =
      case Keyword.fetch!(c.transport, :port) do
        0 -> System.unique_integer([:positive])
        port -> port
      end

    {:ok, wire} = Wire.start(server: self())

    case :global.register_name({__MODULE__, port}, wire) do
      :yes ->
        {:ok, %{wire: wire, port: port}}

      :no ->
        Wire.close(wire, :server)
        {:error, :eaddrinuse}
    end
  end

  @impl true
  def port(listener), do: listener.port

  @impl true
  def close_listener(listener), do: Wire.close(listener.wire, :server)

  @impl true
  def accept(listener) do
    with {:ok, wire} <- Wire.recv(listener.wire, :server, :infinity) do
      :ok = Wire.own(wire, :server, self())
      {:ok, conn(wire, :server, listener.port)}
    end
  end

  @impl true
  def handshake(pending, _), do: {:ok, pending}

  @impl true
  def discard(pending), do: close(pending, nil, 0)

  @impl true
  def connect(c) do
    port = Keyword.fetch!(c.transport, :port)

    case :global.whereis_name({__MODULE__, port}) do
      :undefined ->
        {:error, :connect_failed}

      listener ->
        # The listener owns the server side until it is accepted.
        {:ok, wire} = Wire.start(client: self(), server: listener)
        Wire.put(listener, :server, wire)
        {:ok, conn(wire, :client, port)}
    end
  end

  defp conn(wire, side, port),
    do: %{wire: wire, side: side, port: port, stalled: MapSet.new(), queues: %{}, calls: []}

  @impl true
  def controlling_process(conn, pid), do: Wire.own(conn.wire, conn.side, pid)

  @impl true
  def peername(conn), do: {:ok, {{127, 0, 0, 1}, conn.port}}

  @impl true
  def recv_control(conn, timeout),
    do: conn.wire |> Wire.recv(conn.side, timeout) |> Tuple.insert_at(2, conn)

  @impl true
  def send_control(conn, frame) do
    deliver(conn, frame)
    {:ok, conn}
  end

  @impl true
  def activate(conn), do: conn

  @impl true
  def next(conn) do
    Wire.next(conn.wire, conn.side)
    conn
  end

  @impl true
  def send_message(conn, lane, ref, frame) do
    if lane in conn.stalled do
      {:pending,
       %{conn | queues: Map.update(conn.queues, lane, [{ref, frame}], &(&1 ++ [{ref, frame}]))}}
    else
      deliver(conn, frame)
      {:ok, conn}
    end
  end

  @impl true
  def handle_message({__MODULE__, :control, {pid, ref}, request}, conn) do
    {reply, events, conn} = handle_control(request, conn)
    send(pid, {ref, reply})
    {events, conn}
  end

  def handle_message({__MODULE__, wire, item}, %{wire: wire} = conn) do
    case item do
      {:ok, frame} -> {[{:frame, frame}], conn}
      {:error, :closed} -> {[{:closed, :transport_closed}], conn}
    end
  end

  def handle_message(_, _), do: :unknown

  defp handle_control({:stall, lane}, conn),
    do: {:ok, [], %{conn | stalled: MapSet.put(conn.stalled, lane)}}

  defp handle_control({:resume, lane}, conn) do
    {writes, queues} = Map.pop(conn.queues, lane, [])

    events =
      for {ref, frame} <- writes do
        deliver(conn, frame)
        {:sent, ref}
      end

    {:ok, events, %{conn | queues: queues, stalled: MapSet.delete(conn.stalled, lane)}}
  end

  defp handle_control({:fail, lane, before}, conn) do
    {[{ref, _}], conn} = get_and_update_in(conn.queues[lane], &Enum.split(&1, 1))
    {:ok, before ++ [{:send_failed, ref}], conn}
  end

  defp handle_control({type, events}, conn) when type in [:report, :late],
    do: {:ok, events, conn}

  defp handle_control({:refs, lane}, conn),
    do: {for({ref, _} <- Map.get(conn.queues, lane, []), do: ref), [], conn}

  defp handle_control(:calls, conn), do: {Enum.reverse(conn.calls), [], conn}

  @impl true
  def own_message?(message) when elem(message, 0) == __MODULE__, do: true
  def own_message?(_), do: false

  @impl true
  def await(conn) do
    receive do
      {__MODULE__, :control, _, {:late, _}} = message ->
        result = await(conn)
        send(self(), message)
        result

      message when elem(message, 0) == __MODULE__ ->
        case handle_message(message, conn) do
          {[], conn} -> await(conn)
          :unknown -> await(conn)
          result -> result
        end
    end
  end

  # Only recorded, so tests here prove nothing about ordering across phases.
  @impl true
  def ordering_point(conn, point), do: record(conn, {:ordering_point, point})

  @impl true
  def allow_lanes(conn), do: record(conn, :allow_lanes)

  @impl true
  def close(conn, last_frame, timeout_ms) do
    # A graceful close waits for unfinished sends, but never settles them.
    if last_frame && Enum.any?(conn.queues, fn {_, writes} -> writes != [] end),
      do: Process.sleep(timeout_ms)

    if is_binary(last_frame), do: deliver(conn, last_frame)
    Wire.close(conn.wire, conn.side)
  end

  defp record(conn, call), do: %{conn | calls: [call | conn.calls]}

  defp deliver(%{side: :client} = conn, frame), do: Wire.put(conn.wire, :server, frame)
  defp deliver(%{side: :server} = conn, frame), do: Wire.put(conn.wire, :client, frame)
end
