defmodule NodeWire.ListenerTest do
  use ExUnit.Case

  test "running out of file descriptors keeps connections and resumes accepting" do
    paths = Enum.flat_map(:code.get_path(), &[~c"-pa", &1])
    shell = ~c"ulimit -n 256 && exec erl \"$@\""

    {:ok, peer, _} =
      :peer.start_link(%{
        connection: :standard_io,
        exec: {~c"/bin/sh", [~c"-c", shell, ~c"sh"]},
        args: paths
      })

    result = :peer.call(peer, NodeWire.TestFdExhaustion, :run, [], 15_000)
    :peer.stop(peer)

    assert result == %{
             limit_reached: :emfile,
             same_listener: true,
             connection_kept: true,
             accepts_again: true
           }
  end
end
