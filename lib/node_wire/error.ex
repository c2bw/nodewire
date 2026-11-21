defmodule NodeWire.Error do
  @moduledoc """
  Sanitized failure metadata returned by validation/codec paths and lifecycle observation.

  `:stage` locates the failure (for example `:decode`, `:validation`, `:callback`,
  `:encode` or `:outgoing_validation`). `:code` is a safe reason atom, or the
  callback name for callback exceptions. `:connection_id` identifies the failed
  instance. Exception text and arbitrary callback data are omitted from formatted
  messages and inspection.

  `:retryable?` defaults to false and is reserved metadata; it does not determine
  client reconnection. The client's reason classification and configured
  reconnect policy govern automatic attempts. Not every API error is this
  struct: callers must also handle reason atoms and unknown-outcome tuples.
  """
  defexception [:stage, :code, :connection_id, retryable?: false]

  @type t :: %__MODULE__{
          stage: atom() | nil,
          code: atom() | nil,
          connection_id: reference() | nil,
          retryable?: boolean()
        }
  @doc false
  def message(e), do: "NodeWire failure at #{safe(e.stage)}: #{safe(e.code)}"
  defp safe(value) when is_atom(value), do: Atom.to_string(value)
  defp safe(_), do: "redacted"
end

defimpl Inspect, for: NodeWire.Error do
  import Inspect.Algebra

  def inspect(error, opts) do
    safe = fn value -> if is_atom(value), do: value, else: :redacted end

    concat([
      "#NodeWire.Error<",
      to_doc(
        %{
          stage: safe.(error.stage),
          code: safe.(error.code),
          retryable?: error.retryable? == true
        },
        opts
      ),
      ">"
    ])
  end
end
