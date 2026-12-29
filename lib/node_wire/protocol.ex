defmodule NodeWire.Protocol do
  @moduledoc """
  Declares the messages two endpoints can exchange, and their version and codec.

  See [Protocols and validation](protocols.html) for choosing a codec and changing a
  released protocol.

      defmodule MyApp.Wire do
        use NodeWire.Protocol,
          id: "myapp.agent", version: 1, codec: :json,
          capabilities: ["echo.v1"]

        message :echo, id: 1
      end

  Required options are `:id` (a family identifier up to 128 bytes), `:version`
  (1..65535), and `:codec` (`:json` or `:erlang_term`). `:capabilities` defaults
  to an empty list, with at most 32 unique identifiers of at most 64 bytes.
  Identifiers begin with a lowercase ASCII letter and contain only lowercase
  letters, digits, periods, underscores and hyphens. Declare at least one
  message with a unique atom name and numeric ID in 1..65535. A message can also have
  an `:order`; see `message/2`.

  Incompatible message changes require a new version. All configured modules
  must belong to one family and have distinct versions; at most eight versions
  may be configured on an endpoint.

  ## Generated functions

  Each protocol module has `protocol_id/0`, `version/0`, `codec/0`, `codec_name/0`,
  `capabilities/0`, `message_types/0`, `message_order/0`, `encode/1` and `decode/1`. The last
  two work on one frame without its length prefix, and return
  `{:error, :invalid_payload}` for invalid input. They do not check phases, size
  limits or handler validation.
  """
  @type codec :: :json | :erlang_term
  @doc false
  defmacro __using__(opts) do
    quote do
      import NodeWire.Protocol, only: [message: 2]
      Module.register_attribute(__MODULE__, :nw_messages, accumulate: true)
      @nw_options unquote(opts)
      @before_compile NodeWire.Protocol
    end
  end

  @doc """
  Declares an application message atom with a unique `:id` in 1..65535.

  `:order` names the group the message is ordered within, or is `:none` if it may
  arrive in any order. Without it the message is ordered with all others that omit
  it. `:default` and `nil` can't be used. A `:key` given when sending splits a group
  further.

      message :chunk, id: 2, order: :files

  Only the sender's declaration counts, so changing it doesn't need a new version. TLS
  delivers everything in order anyway. See [Ordering](ordering.html).
  """
  defmacro message(name, opts) do
    quote do: @nw_messages(NodeWire.Protocol.declaration(unquote(name), unquote(opts)))
  end

  @doc false
  def declaration(name, opts),
    do: {name, Keyword.fetch!(opts, :id), Keyword.fetch(opts, :order)}

  # The sender's ordered queue for a message. An unknown name is rejected elsewhere.
  @doc false
  @spec lane(module(), atom(), keyword()) ::
          {:ok, NodeWire.Transport.lane()} | {:error, :key_not_supported}
  def lane(module, name, opts) do
    case {Map.fetch(module.message_order(), name), Keyword.get(opts, :key)} do
      {:error, _} -> {:ok, :default}
      {{:ok, order}, nil} when order in [:default, :none] -> {:ok, order}
      {{:ok, order}, _} when order in [:default, :none] -> {:error, :key_not_supported}
      {{:ok, group}, nil} -> {:ok, {group, :unkeyed}}
      {{:ok, group}, key} -> {:ok, {group, {:key, key}}}
    end
  end

  @doc false
  def identifier?(s, max),
    do: is_binary(s) and byte_size(s) in 1..max and Regex.match?(~r/\A[a-z][a-z0-9._-]*\z/, s)

  @doc false
  def capabilities?(caps),
    do:
      is_list(caps) and length(caps) <= 32 and length(Enum.uniq(caps)) == length(caps) and
        Enum.all?(caps, &identifier?(&1, 64))

  @doc false
  defmacro __before_compile__(env) do
    opts = Module.get_attribute(env.module, :nw_options)
    messages = Module.get_attribute(env.module, :nw_messages)
    id = Keyword.fetch!(opts, :id)
    version = Keyword.fetch!(opts, :version)
    codec = Keyword.fetch!(opts, :codec)
    caps = Keyword.get(opts, :capabilities, [])

    unless identifier?(id, 128) and version in 1..65535 and codec in [:erlang_term, :json] and
             capabilities?(caps) and messages != [] and
             Enum.all?(messages, fn {n, i, o} ->
               is_atom(n) and i in 1..65535 and order?(o)
             end) and
             length(Enum.uniq_by(messages, &elem(&1, 0))) == length(messages) and
             length(Enum.uniq_by(messages, &elem(&1, 1))) == length(messages),
           do: raise(ArgumentError, "invalid NodeWire protocol declaration")

    types = Map.new(messages, fn {n, i, _} -> {n, i} end)

    orders =
      Map.new(messages, fn
        {n, _, {:ok, order}} -> {n, order}
        {n, _, :error} -> {n, :default}
      end)

    quote do
      @doc "Returns the protocol family identifier."
      @spec protocol_id() :: String.t()
      def protocol_id, do: unquote(id)
      @doc "Returns the immutable protocol version."
      @spec version() :: pos_integer()
      def version, do: unquote(version)
      @doc "Returns the application codec."
      @spec codec() :: NodeWire.Protocol.codec()
      def codec, do: unquote(codec)
      @doc "Returns the codec identifier used in negotiation."
      @spec codec_name() :: String.t()
      def codec_name, do: unquote(NodeWire.Codec.name(codec))
      @doc "Returns sorted advertised capabilities."
      @spec capabilities() :: [String.t()]
      def capabilities, do: unquote(Enum.sort(caps))
      @doc "Returns the map of declared message names to numeric IDs."
      @spec message_types() :: %{atom() => pos_integer()}
      def message_types, do: unquote(Macro.escape(types))
      @doc "Returns the map of declared message names to their order."
      @spec message_order() :: %{atom() => :default | :none | atom()}
      def message_order, do: unquote(Macro.escape(orders))
      @doc "Encodes an inner application frame without session or handler validation."
      @spec encode(NodeWire.message()) :: {:ok, binary()} | {:error, :invalid_payload}
      def encode(message), do: NodeWire.Protocol.encode(__MODULE__, message)
      @doc "Decodes an inner application frame without handler validation."
      @spec decode(binary()) :: {:ok, NodeWire.message()} | {:error, :invalid_payload}
      def decode(frame), do: NodeWire.Protocol.decode(__MODULE__, frame)
    end
  end

  defp order?(:error), do: true
  defp order?({:ok, order}), do: is_atom(order) and order not in [nil, :default]

  @doc false
  def encode(module, {name, payload}) do
    with {:ok, id} <- Map.fetch(module.message_types(), name),
         {:ok, data} <- NodeWire.Codec.encode(module.codec(), payload) do
      {:ok, NodeWire.Wire.encode(2, id, data)}
    else
      _ -> {:error, :invalid_payload}
    end
  end

  @doc false
  def decode(module, frame) do
    with {:ok, 2, id, data} <- NodeWire.Wire.decode(frame),
         {name, ^id} <- Enum.find(module.message_types(), fn {_, n} -> n == id end),
         {:ok, payload} <- NodeWire.Codec.decode(module.codec(), data) do
      {:ok, {name, payload}}
    else
      _ -> {:error, :invalid_payload}
    end
  end
end
