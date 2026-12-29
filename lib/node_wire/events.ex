defmodule NodeWire.Events do
  @moduledoc false
  require Logger

  def emit(event, conn, reason \\ nil, measurements \\ %{}, metadata \\ %{}) do
    metadata =
      Map.merge(metadata, %{
        connection_id: conn.id,
        server: conn.endpoint,
        protocol_id: if(conn.protocol, do: conn.protocol.protocol_id(), else: nil),
        role: conn.role,
        transport: conn.transport,
        phase: conn.phase,
        protocol_version: conn.protocol_version,
        reason: reason
      })

    :telemetry.execute([:node_wire, event], measurements, metadata)
    Logger.debug("nodewire #{event}", Map.to_list(metadata))
  end

  def timed(event, conn, metadata, fun) do
    started = System.monotonic_time()

    try do
      fun.()
    after
      finished(event, conn, metadata, started)
    end
  end

  def finished(event, conn, metadata, started) do
    {:message_queue_len, depth} = Process.info(self(), :message_queue_len)

    emit(
      event,
      conn,
      nil,
      Map.merge(Map.take(metadata, [:bytes]), %{
        duration: System.monotonic_time() - started,
        queue_depth: depth
      }),
      Map.drop(metadata, [:bytes])
    )
  end

  def reason(%NodeWire.Error{} = error) do
    %NodeWire.Error{
      stage: safe_code(error.stage),
      code: safe_code(error.code),
      connection_id: if(is_reference(error.connection_id), do: error.connection_id),
      retryable?: error.retryable? == true
    }
  end

  def reason(reason) when is_atom(reason), do: reason
  def reason(_reason), do: :internal_error

  defp safe_code(code) when is_atom(code), do: code
  defp safe_code(_), do: :application_rejected
end
