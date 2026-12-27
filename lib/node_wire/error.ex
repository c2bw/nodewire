defmodule NodeWire.Error do
  @moduledoc """
  Describes a rejected message or a failed callback, without sensitive details.

    * `:stage` — where it failed, such as `:decode`, `:validation`, `:callback`,
      `:encode` or `:outgoing_validation`.
    * `:code` — the reason, or the callback's name if it raised.
    * `:connection_id` — the connection's `id`.
    * `:retryable?` — reserved; it does not affect whether a client reconnects.

  Exception messages, payloads and callback data are left out. Not every error is
  this struct: functions also return reason atoms and `{:outcome_unknown, reason}`.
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
