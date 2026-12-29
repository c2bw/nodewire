# peer.exs running the published 0.1.3.
Mix.install([{:node_wire, "== 0.1.3"}])

if Code.ensure_loaded?(NodeWire.Transport), do: raise("not running the published 0.1.3")

# "install" only fetches and compiles, ahead of the timed run.
if System.argv() != ["install"], do: Code.require_file("peer.exs", __DIR__)
