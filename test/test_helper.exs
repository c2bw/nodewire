# On QUIC, only the files tagged :shared run, without their :tls_only tests.
exclude =
  if NodeWire.TestTLS.name() == :quic do
    unshared =
      for file <- Path.wildcard(Path.join(__DIR__, "*_test.exs")),
          not String.contains?(File.read!(file), "@moduletag :shared"),
          do: {:file, file}

    [:tls_only | unshared]
  else
    []
  end

ExUnit.start(exclude: exclude)
Logger.configure(level: :warning)
