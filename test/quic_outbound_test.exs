defmodule NodeWire.QuicOutboundTest do
  use ExUnit.Case, async: true
  alias NodeWire.Transport.QUIC.{Outbound, Record}

  @a {:files, {:key, "a"}}
  @b {:files, {:key, "b"}}
  @c {:files, {:key, "c"}}

  # Writes become {:write, target, records}, so assertions show what crosses the network.
  defp readable({commands, state}), do: {Enum.map(commands, &readable_command/1), state}

  defp readable_command({:write, target, _ref, data}),
    do: {:write, target, records(IO.iodata_to_binary(data))}

  defp readable_command(command), do: command

  defp records(""), do: []

  defp records(data) do
    {:ok, type, length, rest} = Record.header(data)
    <<body::binary-size(^length), rest::binary>> = rest
    {:ok, value} = Record.body(type, body)
    [{type, value} | records(rest)]
  end

  defp send(state, lane, frame),
    do: state |> Outbound.send(lane, make_ref(), frame) |> readable()

  defp written(state, target), do: state |> Outbound.written(target) |> readable()
  defp point(state, point), do: state |> Outbound.ordering_point(point) |> readable()

  defp done(state, number) do
    {:ok, commands, state} = Outbound.done(state, number)
    readable({commands, state})
  end

  # Sends on a lane and finishes the write, leaving it idle.
  defp idle_lane(state, lane, number) do
    {_, state} = send(state, lane, "first")
    {[{:idle_timer, ^number, token}], state} = written(state, number)
    {token, state}
  end

  # Sends and writes default messages.
  defp defaults(state, count) do
    Enum.reduce(1..count//1, state, fn n, state ->
      {[{:write, :default, _}], state} = send(state, :default, "default #{n}")
      {[], state} = written(state, :default)
      state
    end)
  end

  test "default messages share one target" do
    [first, second] = [make_ref(), make_ref()]
    {commands, s} = Outbound.send(Outbound.new(16), :default, first, "1")
    assert [{:write, :default, ^first, data}] = commands
    assert records(IO.iodata_to_binary(data)) == [lane: {0, 0}, frame: "1"]

    assert {[], s} = Outbound.send(s, :default, second, "2")
    assert {[{:write, :default, ^second, data}], s} = Outbound.written(s, :default)
    assert records(IO.iodata_to_binary(data)) == [frame: "2"]
    assert {[], _} = Outbound.written(s, :default)
  end

  test "each key gets its own lane" do
    {commands, s} = send(Outbound.new(16), @a, "a1")
    assert commands == [{:open, 1}, {:write, 1, [lane: {1, 0}, frame: "a1"]}]
    {commands, s} = send(s, @b, "b1")
    assert commands == [{:open, 2}, {:write, 2, [lane: {2, 0}, frame: "b1"]}]

    assert {[], s} = send(s, @a, "a2")
    assert {[{:write, 1, [frame: "a2"]}], _} = written(s, 1)
  end

  test "keys that are equal but not identical are different" do
    {_, s} = send(Outbound.new(1), @a, "a")
    {[], s} = send(s, {:files, {:key, 1}}, "integer")
    {[], s} = send(s, {:files, {:key, 1.0}}, "float")
    {[{:finish, 1}], s} = written(s, 1)
    {[{:open, 2}, {:write, 2, [_, frame: "integer"]}], s} = done(s, 1)
    assert {[{:finish, 2}], s} = written(s, 2)
    assert {[{:open, 3}, {:write, 3, [_, frame: "float"]}], _} = done(s, 2)
  end

  test "lanes carry the barrier" do
    s = defaults(Outbound.new(16), 3)
    {[], s} = point(s, :enter)
    s = defaults(s, 1)
    assert {[{:open, 1}, {:write, 1, [lane: {1, 3}, frame: "a"]}], _} = send(s, @a, "a")
  end

  test "independent messages use the least busy of four lanes" do
    s =
      for {size, number} <- Enum.with_index([30, 20, 5, 10], 1), reduce: Outbound.new(16) do
        s ->
          {commands, s} = send(s, :none, String.duplicate("x", size))
          assert [{:open, ^number}, {:write, ^number, _}] = commands
          s
      end

    assert {[], s} = send(s, :none, "fifth!")
    # Lane 3 now has 11 bytes, so lane 4 has the fewest.
    assert {[], s} = send(s, :none, "sixth")
    assert {[{:write, 3, [frame: "fifth!"]}], s} = written(s, 3)
    assert {[{:write, 4, [frame: "sixth"]}], s} = written(s, 4)

    assert {[{:idle_timer, 3, _}], s} = written(s, 3)
    assert {[{:write, 3, [frame: "seventh"]}], _} = send(s, :none, "seventh")
  end

  test "independent messages share what a small table allows" do
    {[{:open, 1}, _], s} = send(Outbound.new(2), :none, "1")
    {[{:open, 2}, _], s} = send(s, :none, "2")
    assert {[], s} = send(s, :none, "3")
    assert {[{:write, 1, [frame: "3"]}], _} = written(s, 1)
  end

  test "an idle lane is finished and its key waits for DONE" do
    {token, s} = idle_lane(Outbound.new(16), @a, 1)
    assert {[{:finish, 1}], s} = Outbound.idle(s, 1, token)
    assert {[], s} = send(s, @a, "second")
    assert {[], s} = send(s, @a, "third")
    # Other keys don't wait with it.
    assert {[{:open, 2}, _], s} = send(s, @b, "b")

    assert {[{:open, 3}, {:write, 3, [lane: {3, 0}, frame: "second"]}], s} = done(s, 1)
    assert {[{:write, 3, [frame: "third"]}], _} = written(s, 3)
  end

  test "a stale idle timer does nothing" do
    {token, s} = idle_lane(Outbound.new(16), @a, 1)
    {[{:write, 1, _}], s} = send(s, @a, "second")
    assert {[], s} = Outbound.idle(s, 1, token)
    {[{:idle_timer, 1, newer}], s} = written(s, 1)
    assert {[], s} = Outbound.idle(s, 1, token)
    assert {[{:finish, 1}], s} = Outbound.idle(s, 1, newer)
    assert {[], s} = Outbound.idle(s, 1, newer)
    {[], s} = done(s, 1)
    assert {[], _} = Outbound.idle(s, 1, newer)
  end

  test "a full table finishes an idle lane for a new key" do
    {_, s} = idle_lane(Outbound.new(1), @a, 1)
    assert {[{:finish, 1}], s} = send(s, @b, "b")
    assert {[{:open, 2}, {:write, 2, [lane: {2, 0}, frame: "b"]}], _} = done(s, 1)
  end

  test "only as many idle lanes are finished as are needed" do
    {_, s} = idle_lane(Outbound.new(2), @a, 1)
    {_, s} = idle_lane(s, @b, 2)
    assert {[{:finish, 1}], s} = send(s, @c, "c1")
    assert {[], s} = send(s, @c, "c2")
    assert {[{:finish, 2}], _} = send(s, @a, "a")
  end

  test "waiting keys are served in order" do
    {_, s} = send(Outbound.new(1), @a, "a")
    {[], s} = send(s, @b, "b")
    {[], s} = send(s, @c, "c")
    assert {[{:finish, 1}], s} = written(s, 1)
    # The key that lost its lane goes to the back.
    assert {[], s} = send(s, @a, "a2")
    assert {[{:open, 2}, {:write, 2, [_, frame: "b"]}], s} = done(s, 1)
    assert {[{:finish, 2}], s} = written(s, 2)
    assert {[{:open, 3}, {:write, 3, [_, frame: "c"]}], s} = done(s, 2)
    assert {[{:finish, 3}], s} = written(s, 3)
    assert {[{:open, 4}, {:write, 4, [_, frame: "a2"]}], _} = done(s, 3)
  end

  test "a busy lane is retired for a waiting key" do
    {_, s} = send(Outbound.new(1), @a, "a1")
    {[], s} = send(s, @a, "a2")
    {[], s} = send(s, @b, "b")
    {[], s} = send(s, @a, "a3")
    # What the lane already had goes out, and nothing more.
    assert {[{:write, 1, [frame: "a2"]}], s} = written(s, 1)
    assert {[{:finish, 1}], s} = written(s, 1)
    assert {[{:open, 2}, {:write, 2, [_, frame: "b"]}], s} = done(s, 1)
    assert {[{:finish, 2}], s} = written(s, 2)
    assert {[{:open, 3}, {:write, 3, [_, frame: "a3"]}], _} = done(s, 2)
  end

  test "only as many busy lanes are retired as are needed" do
    {_, s} = send(Outbound.new(3), @a, "a")
    {_, s} = send(s, @b, "b")
    {_, s} = send(s, @c, "c")
    {[], s} = send(s, {:files, :unkeyed}, "d1")
    {[], s} = send(s, {:files, :unkeyed}, "d2")
    # Only the longest-open lane was retired: the others still take messages.
    {[], s} = send(s, @b, "b2")
    {[], s} = send(s, @c, "c2")
    assert {[{:write, 2, [frame: "b2"]}], s} = written(s, 2)
    assert {[{:write, 3, [frame: "c2"]}], s} = written(s, 3)
    assert {[{:finish, 1}], _} = written(s, 1)
  end

  test "an idle lane serves a waiting key before a slow retiring one" do
    {_, s} = send(Outbound.new(2), @a, "a")
    {_, s} = send(s, @b, "b")
    {[], s} = send(s, @c, "c")
    assert {[{:finish, 2}], s} = written(s, 2)
    assert {[{:open, 3}, {:write, 3, [_, frame: "c"]}], s} = done(s, 2)
    assert {[{:finish, 1}], _} = written(s, 1)
  end

  test "a retiring independent lane takes no new messages" do
    {_, s} = send(Outbound.new(2), :none, "1")
    {_, s} = send(s, :none, "22")
    {[], s} = send(s, @a, "a")
    # Lane 1 has fewer bytes, but is retiring.
    {[], s} = send(s, :none, "3")
    assert {[{:finish, 1}], s} = written(s, 1)
    assert {[{:open, 3}, {:write, 3, [_, frame: "a"]}], s} = done(s, 1)
    assert {[{:write, 2, [frame: "3"]}], _} = written(s, 2)
  end

  # The SYNC can't wait for the lanes: a receiver that isn't ready reads them only once it
  # reaches the SYNC, and a large write completes only once it is read.
  test "leaving ready syncs at once and holds later work until lanes finish" do
    {_, s} = send(Outbound.new(16), @a, "a")
    {_, s} = send(s, @b, "b")
    assert {[{:write, :default, [lane: {0, 0}, sync: 2]}], s} = point(s, :leave)
    assert {[], s} = send(s, :default, "after")
    assert {[], s} = written(s, :default)
    assert {[{:finish, 1}], s} = written(s, 1)
    assert {[{:finish, 2}, {:write, :default, [frame: "after"]}], _} = written(s, 2)
  end

  test "leaving ready finishes idle lanes at once" do
    {token, s} = idle_lane(Outbound.new(16), @a, 1)
    assert {[{:finish, 1}, {:write, :default, [_, sync: 1]}], s} = point(s, :leave)
    assert {[], _} = Outbound.idle(s, 1, token)
  end

  test "work after leaving waits for messages without a lane" do
    {_, s} = send(Outbound.new(1), @a, "a")
    {[], s} = send(s, @b, "b")
    {[{:write, :default, [_, sync: 1]}], s} = point(s, :leave)
    {[], s} = send(s, :default, "after")
    {[], s} = written(s, :default)
    {[{:finish, 1}], s} = written(s, 1)
    assert {[{:open, 2}, {:write, 2, [_, frame: "b"]}, sync], s} = done(s, 1)
    assert sync == {:write, :default, [sync: 2]}
    assert {[], s} = written(s, :default)
    assert {[{:finish, 2}, {:write, :default, [frame: "after"]}], _} = written(s, 2)
  end

  test "each lane opened while leaving is synced" do
    {_, s} = send(Outbound.new(1), @a, "a")
    {[], s} = send(s, @b, "b")
    {[], s} = send(s, @c, "c")
    assert {[{:write, :default, [_, sync: 1]}], s} = point(s, :leave)
    {[], s} = written(s, :default)
    {[{:finish, 1}], s} = written(s, 1)
    assert {[{:open, 2}, {:write, 2, _}, {:write, :default, [sync: 2]}], s} = done(s, 1)
    {[], s} = written(s, :default)
    {[{:finish, 2}], s} = written(s, 2)
    assert {[{:open, 3}, {:write, 3, _}, {:write, :default, [sync: 3]}], s} = done(s, 2)
    {[], s} = written(s, :default)
    assert {[{:finish, 3}], _} = written(s, 3)
  end

  # The barrier counts messages, not SYNCs. With none sent between the two points it is
  # already met, so a new lane could be read before the receiver reaches the SYNC.
  test "entering again without a default message waits for the earlier lanes" do
    {_, s} = send(Outbound.new(16), @a, "a")
    {_, s} = send(s, @b, "b")
    {[{:write, :default, [_, sync: 2]}], s} = point(s, :leave)
    {[], s} = point(s, :enter)
    {[], s} = send(s, @c, "c")
    {[], s} = send(s, :none, "none")
    {[{:finish, 1}], s} = written(s, 1)
    {[{:finish, 2}], s} = written(s, 2)
    assert {[], s} = done(s, 1)
    assert {[{:open, 3}, {:write, 3, [_, frame: "c"]}, {:open, 4}, _], _} = done(s, 2)
  end

  test "lanes opened while leaving are waited for too" do
    {_, s} = send(Outbound.new(1), @a, "a")
    {[], s} = send(s, @b, "b")
    {[_sync], s} = point(s, :leave)
    {[], s} = point(s, :enter)
    {[], s} = send(s, @c, "c")
    {[], s} = written(s, :default)
    {[{:finish, 1}], s} = written(s, 1)
    {[{:open, 2}, {:write, 2, _}, {:write, :default, [sync: 2]}], s} = done(s, 1)
    assert {[{:finish, 2}], s} = written(s, 2)
    assert {[{:open, 3}, {:write, 3, [_, frame: "c"]}], _} = done(s, 2)
  end

  test "entering again after a default message doesn't wait" do
    {_, s} = idle_lane(Outbound.new(16), @a, 1)
    {[_, _], s} = point(s, :leave)
    {[], s} = written(s, :default)
    s = defaults(s, 1)
    {[], s} = point(s, :enter)
    assert {[{:open, 2}, {:write, 2, [lane: {2, 1}, frame: "b"]}], _} = send(s, @b, "b")
  end

  test "held work stops at the next ordering point" do
    {_, s} = send(Outbound.new(16), @a, "a")
    {[{:write, :default, [_, sync: 1]}], s} = point(s, :leave)
    {[], s} = send(s, :default, "between")
    {[], s} = point(s, :enter)
    {[], s} = send(s, @b, "b")
    {[], s} = point(s, :leave)
    {[], s} = send(s, :default, "last")
    {[], s} = written(s, :default)

    {[{:finish, 1}, {:write, :default, [frame: "between"]}, {:open, 2}, {:write, 2, records}], s} =
      written(s, 1)

    assert records == [lane: {2, 1}, frame: "b"]
    assert {[{:write, :default, [sync: 2]}], s} = written(s, :default)
    assert {[], s} = written(s, :default)
    assert {[{:finish, 2}, {:write, :default, [frame: "last"]}], _} = written(s, 2)
  end

  test "no SYNC without lanes" do
    {[], s} = point(Outbound.new(16), :enter)
    assert {[], s} = point(s, :leave)
    assert {[{:write, :default, [_, frame: "after"]}], _} = send(s, :default, "after")
  end

  test "close syncs, sends CLOSE and finishes" do
    {_, s} = send(Outbound.new(16), @a, "a")
    assert {[{:write, :default, [_, sync: 1]}], s} = s |> Outbound.close("bye") |> readable()
    assert {[], s} = send(s, :default, "too late")
    assert {[], s} = written(s, :default)
    assert {[{:finish, 1}, {:write, :default, [frame: "bye"]}], s} = written(s, 1)
    assert {[], s} = send(s, @a, "too late")
    assert {[{:finish, :default}], s} = written(s, :default)
    assert {[], _} = done(s, 1)
  end

  test "close without a last frame finishes every lane" do
    {_, s} = send(Outbound.new(16), @a, "a")
    assert {[{:write, :default, [_, sync: 1]}], s} = s |> Outbound.close(nil) |> readable()
    assert {[], s} = written(s, :default)
    refute Outbound.closed?(s)
    assert {[{:finish, 1}, {:finish, :default}], s} = written(s, 1)
    assert Outbound.closed?(s)
    assert {[], _} = send(s, :default, "too late")
  end

  test "close without a last frame waits for a default message" do
    {_, s} = send(Outbound.new(16), :default, "a")
    {[], s} = Outbound.close(s, nil)
    refute Outbound.closed?(s)
    assert {[{:finish, :default}], s} = written(s, :default)
    assert Outbound.closed?(s)
  end

  test "close leaves a default lane alone that was never written to" do
    assert {[], s} = Outbound.close(Outbound.new(16), nil)
    assert Outbound.closed?(s)
  end

  test "close follows an ordering point that is still finishing" do
    {_, s} = send(Outbound.new(16), @a, "a")
    {[{:write, :default, [_, sync: 1]}], s} = point(s, :leave)
    {[], s} = send(s, :default, "last")
    {[], s} = s |> Outbound.close("bye") |> readable()
    {[], s} = written(s, :default)
    assert {[{:finish, 1}, {:write, :default, [frame: "last"]}], s} = written(s, 1)
    assert {[{:write, :default, [frame: "bye"]}], s} = written(s, :default)
    assert {[{:finish, :default}], _} = written(s, :default)
  end

  test "DONE for a lane that isn't finishing is an error" do
    {_, s} = send(Outbound.new(16), @a, "a")
    assert Outbound.done(s, 1) == {:error, :invalid_lane}
    assert Outbound.done(s, 99) == {:error, :invalid_lane}
    {[{:idle_timer, 1, token}], s} = written(s, 1)
    assert Outbound.done(s, 1) == {:error, :invalid_lane}
    {[{:finish, 1}], s} = Outbound.idle(s, 1, token)
    {[], s} = done(s, 1)
    assert Outbound.done(s, 1) == {:error, :invalid_lane}
  end

  test "inspecting shows no keys or messages" do
    {_, s} = send(Outbound.new(1), {:files, {:key, "secret-key"}}, "secret-frame")
    {[], s} = send(s, {:files, {:key, "secret-other"}}, "secret-frame")
    refute inspect(s, limit: :infinity, printable_limit: :infinity) =~ "secret"
  end
end
