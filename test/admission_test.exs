defmodule NodeWire.AdmissionTest do
  use ExUnit.Case, async: true
  alias NodeWire.Admission

  defp admission(opts) do
    start_supervised!(%{
      id: Admission,
      start: {Admission, :start_link, [self(), opts]}
    })
  end

  test "reserves bytes and message slots until accepted work completes" do
    pid = admission(max_pending_messages: 2, max_pending_bytes: 100)
    assert {:ok, first, %{pending_messages: 1, pending_bytes: 70}} = Admission.checkout(pid, 70)
    assert {:error, :busy, _} = Admission.checkout(pid, 31)
    assert :ok = Admission.accept(pid, first)
    assert {:ok, second, %{pending_messages: 2, pending_bytes: 100}} = Admission.checkout(pid, 30)
    assert {:error, :busy, _} = Admission.checkout(pid, 1)
    Admission.release(pid, first)
    assert {:ok, third, %{pending_messages: 2, pending_bytes: 100}} = Admission.checkout(pid, 70)
    Admission.release(pid, first)
    assert {:error, :busy, _} = Admission.checkout(pid, 1)
    Admission.release(pid, second)
    Admission.release(pid, third)
    assert {:ok, _, %{pending_messages: 1, pending_bytes: 100}} = Admission.checkout(pid, 100)
  end

  test "caller death releases reservations before they enter the session" do
    pid = admission(max_pending_messages: 1, max_pending_bytes: 100)
    owner = self()

    {caller, ref} =
      spawn_monitor(fn ->
        {:ok, token, _} = Admission.checkout(pid, 100)
        send(owner, {:reserved, token})

        receive do
          :finish -> :ok
        end
      end)

    assert_receive {:reserved, token}
    assert {:error, :busy, _} = Admission.checkout(pid, 1)
    send(caller, :finish)
    assert_receive {:DOWN, ^ref, :process, ^caller, :normal}

    eventually(fn ->
      case Admission.checkout(pid, 100) do
        {:ok, replacement, _} ->
          Admission.release(pid, replacement)
          true

        _ ->
          false
      end
    end)

    assert {:error, :stale_connection} = Admission.accept(pid, token)
    assert {:ok, _, %{pending_messages: 1, pending_bytes: 100}} = Admission.checkout(pid, 100)
  end

  test "accepted work remains reserved when its producer exits" do
    pid = admission(max_pending_messages: 1, max_pending_bytes: 100)
    owner = self()

    {caller, ref} =
      spawn_monitor(fn ->
        {:ok, token, _} = Admission.checkout(pid, 100)
        send(owner, {:reserved, token})

        receive do
          :finish -> :ok
        end
      end)

    assert_receive {:reserved, token}
    assert :ok = Admission.accept(pid, token)
    send(caller, :finish)
    assert_receive {:DOWN, ^ref, :process, ^caller, :normal}
    assert {:error, :busy, _} = Admission.checkout(pid, 1)
    Admission.release(pid, token)
    assert {:ok, _, %{pending_messages: 1, pending_bytes: 100}} = Admission.checkout(pid, 100)
  end

  test "session death removes its admission process" do
    owner =
      spawn(fn ->
        receive do
          :finish -> :ok
        end
      end)

    {:ok, pid} = Admission.start_link(owner, max_pending_messages: 1, max_pending_bytes: 100)
    ref = Process.monitor(pid)
    send(owner, :finish)
    # :noproc if the process exits before the monitor is established.
    assert_receive {:DOWN, ^ref, :process, ^pid, reason} when reason in [:normal, :noproc]
    assert {:error, :stale_connection} = Admission.checkout(pid, 1)
  end

  defp eventually(fun, attempts \\ 100)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, attempts) do
    if fun.() do
      :ok
    else
      receive do
      after
        10 -> eventually(fun, attempts - 1)
      end
    end
  end
end
