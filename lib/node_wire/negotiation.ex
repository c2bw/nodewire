defmodule NodeWire.Negotiation do
  @moduledoc false

  # Offered beside the protocol's own capabilities if it has replies. Versions of NodeWire
  # before 0.2.3 ignore it, so it is only agreed on if both sides know calls.
  @calls "nodewire.calls.v1"

  defp capabilities(m) do
    if m.__nodewire__(:replies) == %{},
      do: m.capabilities(),
      else: Enum.sort(Enum.uniq([@calls | m.capabilities()]))
  end

  # Whether calls were agreed on, and the application's own capabilities
  def split_calls(capabilities), do: {@calls in capabilities, capabilities -- [@calls]}

  def validate!(modules) do
    unless is_list(modules) and modules != [] and Enum.all?(modules, &Code.ensure_loaded?/1),
      do: raise(ArgumentError, "protocols must be compiled modules")

    # HELLO permits at most eight offers, one per configured version.
    if length(modules) > 8,
      do: raise(ArgumentError, "protocols must contain at most 8 versions")

    unless length(Enum.uniq(Enum.map(modules, & &1.protocol_id()))) == 1 and
             length(Enum.uniq(Enum.map(modules, & &1.version()))) == length(modules),
           do: raise(ArgumentError, "conflicting protocols")

    modules
  end

  def hello(modules, required, credentials) do
    %{
      "protocol" => hd(modules).protocol_id(),
      "offers" => Enum.map(Enum.sort_by(modules, & &1.version(), :desc), &offer/1),
      "required_capabilities" => Enum.sort(required),
      "credentials" => credentials
    }
  end

  def offer(m),
    do: %{"version" => m.version(), "codec" => m.codec_name(), "capabilities" => capabilities(m)}

  def select(modules, hello, required) do
    matches =
      for m <- modules,
          hello["protocol"] == m.protocol_id(),
          o <- hello["offers"],
          o["version"] == m.version(),
          o["codec"] == m.codec_name(),
          do: {m, Enum.sort(Enum.filter(capabilities(m), &(&1 in o["capabilities"])))}

    candidates =
      Enum.filter(matches, fn {_, c} ->
        Enum.all?(required ++ hello["required_capabilities"], &(&1 in c))
      end)

    case Enum.sort_by(candidates, fn {m, _} -> m.version() end, :desc) do
      [chosen | _] -> {:ok, chosen}
      [] -> {:error, if(matches == [], do: :incompatible_protocol, else: :missing_capabilities)}
    end
  end

  def accept(modules, map, required) do
    with m when not is_nil(m) <-
           Enum.find(
             modules,
             &(&1.protocol_id() == map["protocol"] and &1.version() == map["version"] and
                 &1.codec_name() == map["codec"])
           ),
         true <- Enum.all?(map["capabilities"], &(&1 in capabilities(m))),
         true <- Enum.all?(required, &(&1 in map["capabilities"])) do
      {:ok, {m, Enum.sort(map["capabilities"])}}
    else
      _ -> {:error, :incompatible_protocol}
    end
  end
end
