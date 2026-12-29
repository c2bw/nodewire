defmodule NodeWire.Transport.QUIC.Outbound do
  @moduledoc false
  # Decides which stream each message goes on. Lanes other than :default may be used only
  # between :enter and :leave: the session sends everything else on :default.
  alias NodeWire.Transport.QUIC.Record

  @none_lanes 4

  @type target :: :default | pos_integer()
  @type command ::
          {:open, pos_integer()}
          | {:write, target(), reference() | nil, iodata()}
          | {:finish, target()}
          | {:idle_timer, pos_integer(), token :: reference()}
  @opaque t :: %__MODULE__{}

  # Keys and messages must not reach logs.
  @derive {Inspect, only: [:max_lanes, :opened, :frames]}
  defstruct [
    :max_lanes,
    # target => lane. A finished lane stays until its DONE arrives.
    :lanes,
    # Lanes opened, and default messages sent, so far.
    opened: 0,
    frames: 0,
    barrier: 0,
    # The last SYNC's number, and `frames` when it was written.
    synced: 0,
    synced_frames: 0,
    # No lane may open while one numbered up to this remains.
    fence: 0,
    # Keys without a lane, oldest first: [{lane, queue}]
    waiting: [],
    # What to do once every lane is finished: nil | :leave | {:close, frame | nil}
    drain: nil,
    held: :queue.new(),
    closed: false,
    commands: []
  ]

  @spec new(pos_integer()) :: t()
  def new(peer_max_lanes) when peer_max_lanes > 0,
    do: %__MODULE__{
      max_lanes: peer_max_lanes,
      lanes: %{default: new_lane(:default, {0, 0}, :queue.new())}
    }

  @spec send(t(), NodeWire.Transport.lane(), reference(), binary()) :: {[command()], t()}
  def send(s, lane, ref, frame), do: s |> submit({:send, lane, ref, frame}) |> flush()

  @spec ordering_point(t(), :enter | :leave) :: {[command()], t()}
  def ordering_point(s, point) when point in [:enter, :leave], do: s |> submit(point) |> flush()

  # Finishes every lane, after a last frame if there is one.
  @spec close(t(), binary() | nil) :: {[command()], t()}
  def close(s, frame), do: s |> submit({:close, frame}) |> flush()

  # Whether everything has been written since close/2.
  @spec closed?(t()) :: boolean()
  def closed?(s), do: s.closed and s.lanes.default.writing == nil

  @spec written(t(), target()) :: {[command()], t()}
  def written(s, target) do
    lane = Map.fetch!(s.lanes, target)
    lane = %{lane | writing: nil, bytes: lane.bytes - lane.writing}
    s = s |> put_lane(target, lane) |> write_next(target)

    if s.lanes[target].writing, do: flush(s), else: s |> emptied(target) |> flush()
  end

  @spec idle(t(), pos_integer(), reference()) :: {[command()], t()}
  def idle(s, number, token) do
    case s.lanes do
      %{^number => %{idle: ^token}} -> s |> finish(number) |> flush()
      _ -> {[], s}
    end
  end

  @spec done(t(), pos_integer()) :: {:ok, [command()], t()} | {:error, :invalid_lane}
  def done(s, number) do
    case s.lanes do
      %{^number => %{finished: true}} ->
        {commands, s} = %{s | lanes: Map.delete(s.lanes, number)} |> advance() |> flush()
        {:ok, commands, s}

      _ ->
        {:error, :invalid_lane}
    end
  end

  defp submit(%{closed: true} = s, _), do: s
  defp submit(%{drain: nil} = s, work), do: run(s, work)
  defp submit(s, work), do: %{s | held: :queue.in(work, s.held)}

  defp run(s, {:send, :default, ref, frame}),
    do: enqueue(%{s | frames: s.frames + 1}, :default, message(ref, frame))

  defp run(s, {:send, key, ref, frame}) do
    case place(s, key) do
      nil -> s |> wait(key, message(ref, frame)) |> advance()
      number -> enqueue(s, number, message(ref, frame))
    end
  end

  # The barrier doesn't count SYNCs. If no message followed the last one, the barrier is met
  # before the receiver reaches that SYNC, so the lanes it covers must be done first.
  defp run(s, :enter),
    do: %{s | barrier: s.frames, fence: if(s.frames > s.synced_frames, do: 0, else: s.synced)}

  defp run(s, :leave), do: advance(%{s | drain: :leave})
  defp run(s, {:close, _} = close), do: advance(%{s | drain: close})

  defp message(ref, frame), do: {ref, Record.encode(:frame, frame), byte_size(frame)}

  # The open lane for a message, or nil if it needs a new one.
  defp place(s, :none) do
    open =
      for {number, %{key: :none, finished: false, retiring: false} = lane} <- s.lanes,
          do: {number, lane}

    idle = Enum.find(open, fn {_, lane} -> lane.writing == nil end)

    cond do
      idle -> elem(idle, 0)
      open == [] -> nil
      length(open) < @none_lanes and room(s) > length(s.waiting) -> nil
      true -> open |> Enum.min_by(fn {number, lane} -> {lane.bytes, number} end) |> elem(0)
    end
  end

  defp place(s, key) do
    Enum.find_value(s.lanes, fn {number, lane} ->
      if lane.key === key and not (lane.finished or lane.retiring), do: number
    end)
  end

  # Compares with ===, as List.keyfind/3 would mix up the keys 1 and 1.0.
  defp wait(s, key, message) do
    waiting =
      case Enum.split_while(s.waiting, fn {other, _} -> other !== key end) do
        {all, []} -> all ++ [{key, :queue.from_list([message])}]
        {before, [{_, queue} | rest]} -> before ++ [{key, :queue.in(message, queue)} | rest]
      end

    %{s | waiting: waiting}
  end

  defp room(s), do: s.max_lanes - (map_size(s.lanes) - 1)

  defp advance(s), do: s |> open_waiting() |> finish_idle() |> retire_busy() |> drain()

  defp open_waiting(s) do
    with true <- room(s) > 0 and not fenced?(s),
         {before, [{key, queue} | rest]} <- Enum.split_while(s.waiting, &finishing?(s, &1)) do
      number = s.opened + 1
      lane = new_lane(key, {number, s.barrier}, queue)

      %{s | waiting: before ++ rest, opened: number}
      |> put_lane(number, lane)
      |> command({:open, number})
      |> write_next(number)
      |> open_waiting()
    else
      _ -> s
    end
  end

  defp fenced?(s),
    do: Enum.any?(s.lanes, fn {target, _} -> target != :default and target <= s.fence end)

  # A key's old lane must be done before it gets another.
  defp finishing?(_, {:none, _}), do: false
  defp finishing?(s, {key, _}), do: Enum.any?(s.lanes, fn {_, lane} -> lane.key === key end)

  defp finish_idle(s) do
    empty =
      for {n, %{writing: nil, finished: false} = lane} when n != :default <- s.lanes,
          do: {n, lane}

    {retiring, idle} = Enum.split_with(empty, fn {_, lane} -> lane.retiring end)
    s = Enum.reduce(retiring, s, fn {number, _}, s -> finish(s, number) end)
    count = if s.drain, do: length(idle), else: uncovered(s, & &1.finished)

    idle |> oldest(count) |> Enum.reduce(s, &finish(&2, &1))
  end

  # A lane that always has something queued would otherwise keep its place forever.
  defp retire_busy(%{drain: nil} = s) do
    count = uncovered(s, &(&1.finished or &1.retiring))

    open =
      for {n, %{finished: false, retiring: false} = lane} when n != :default <- s.lanes,
          do: {n, lane}

    open
    |> oldest(count)
    |> Enum.reduce(s, &put_lane(&2, &1, %{&2.lanes[&1] | retiring: true}))
  end

  defp retire_busy(s), do: s

  # Waiting keys that neither free places nor the lanes giving theirs up can serve.
  defp uncovered(s, leaving?) do
    leaving = Enum.count(s.lanes, fn {_, lane} -> leaving?.(lane) end)
    max(length(s.waiting) - room(s) - leaving, 0)
  end

  defp oldest(lanes, count),
    do: lanes |> Enum.map(&elem(&1, 0)) |> Enum.sort() |> Enum.take(count)

  defp drain(%{drain: nil} = s), do: s

  # Can't wait until the lanes finish. A receiver that isn't ready reads them only once it
  # reaches a SYNC, and until then large writes don't complete and no DONE arrives.
  defp drain(%{opened: opened, synced: synced} = s) when opened != synced,
    do: s |> sync() |> drain()

  defp drain(%{waiting: [_ | _]} = s), do: s

  defp drain(s) do
    if Enum.all?(s.lanes, fn {target, lane} -> target == :default or lane.finished end),
      do: drained(%{s | drain: nil}, s.drain),
      else: s
  end

  defp drained(s, :leave), do: replay(s)

  defp drained(s, {:close, nil}) do
    s = %{s | closed: true, held: :queue.new()}

    # A stream that ends without its :lane record is invalid.
    case s.lanes.default do
      %{writing: nil, header: []} -> command(s, {:finish, :default})
      _ -> s
    end
  end

  defp drained(s, {:close, frame}),
    do: enqueue(%{s | closed: true, held: :queue.new()}, :default, message(nil, frame))

  defp replay(%{drain: nil, closed: false} = s) do
    case :queue.out(s.held) do
      {{:value, work}, held} -> %{s | held: held} |> run(work) |> replay()
      {:empty, _} -> s
    end
  end

  defp replay(s), do: s

  defp sync(s) do
    %{s | synced: s.opened, synced_frames: s.frames}
    |> enqueue(:default, {nil, Record.encode(:sync, s.opened), 0})
  end

  defp new_lane(key, {_, _} = record, queue) do
    bytes = :queue.fold(fn {_, _, size}, sum -> sum + size end, 0, queue)

    %{
      key: key,
      # Goes out with the first write.
      header: Record.encode(:lane, record),
      queue: queue,
      # Bytes of messages queued or being written
      bytes: bytes,
      # Size of the message being written
      writing: nil,
      idle: nil,
      # Writes what it has, then finishes.
      retiring: false,
      finished: false
    }
  end

  defp put_lane(s, target, lane), do: %{s | lanes: Map.put(s.lanes, target, lane)}

  defp enqueue(s, target, {_, _, size} = message) do
    lane = s.lanes[target]
    lane = %{lane | queue: :queue.in(message, lane.queue), bytes: lane.bytes + size, idle: nil}
    s |> put_lane(target, lane) |> write_next(target)
  end

  defp write_next(s, target) do
    lane = s.lanes[target]

    with nil <- lane.writing,
         {{:value, {ref, data, size}}, queue} <- :queue.out(lane.queue) do
      s
      |> put_lane(target, %{lane | queue: queue, writing: size, header: []})
      |> command({:write, target, ref, [lane.header | data]})
    else
      _ -> s
    end
  end

  defp emptied(%{closed: true} = s, :default), do: command(s, {:finish, :default})
  defp emptied(s, :default), do: s

  defp emptied(s, number) do
    s = advance(s)
    lane = s.lanes[number]

    if lane.finished do
      s
    else
      token = make_ref()
      s |> put_lane(number, %{lane | idle: token}) |> command({:idle_timer, number, token})
    end
  end

  defp finish(s, number) do
    s
    |> put_lane(number, %{s.lanes[number] | finished: true, idle: nil})
    |> command({:finish, number})
  end

  defp command(s, command), do: %{s | commands: [command | s.commands]}
  defp flush(s), do: {Enum.reverse(s.commands), %{s | commands: []}}
end
