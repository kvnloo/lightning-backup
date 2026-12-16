defmodule LightningWeb.WorkerSocket do
  # Three limits apply to what a worker sends here:
  #
  # 1. The worker withholds a step's output when its JSON is larger than its
  #    payload limit (`WORKER_MAX_PAYLOAD_MB`, 10 MiB by default), measured
  #    before the output is escaped into a string.
  # 2. The endpoint refuses any message over `max_frame_size` (11 MB, in
  #    `LightningWeb.Endpoint`), counted after decompression. By default the
  #    worker sends a step's output as an escaped JSON string, typically about a
  #    fifth larger, so string outputs over about 9 MB already fail here.
  # 3. `:max_parse_heap_size`, set in connect/1 below from
  #    `WORKER_SOCKET_MAX_DECODE_HEAP_MB` (512 MB by default, 64,000,000 words
  #    on a 64-bit system). Phoenix decodes a message over a sixteenth of it in
  #    a separate process with this heap limit, and closes the socket if
  #    decoding needs more. Phoenix's default, 32 MB, closed the socket for a
  #    3.65 MB message.
  #
  # 512 MB is sized against limit 2: realistic outputs, as strings or JSON,
  # needed at most about 450 MB just under 11 MB. Messages made mostly of very
  # small objects need more: at 512 MB, about 8.5 MB of empty objects, or
  # 10.2 MB of one-key objects, is refused. Revisit this if `max_frame_size`
  # changes.
  #
  # It isn't a cap on memory. It limits one decoding process's heap, checked at
  # garbage collection; large strings live off that heap, the decoded message
  # is copied to the socket process, and every connected worker can decode at
  # once.
  use Phoenix.Socket

  alias Lightning.Workers

  # Phoenix reads `:max_parse_heap_size` from the options given to
  # `use Phoenix.Socket` and to the endpoint's `socket/3`, both fixed at compile
  # time, which it merges when each worker connects. Adding the limit in
  # connect/1 lets a deployment set it without recompiling.
  defoverridable connect: 1, handle_in: 2

  @impl Phoenix.Socket.Transport
  def connect(%{options: options} = transport_config) do
    super(%{
      transport_config
      | options:
          Keyword.put(
            options,
            :max_parse_heap_size,
            Lightning.Config.worker_socket_max_parse_heap_size()
          )
    })
  end

  # Phoenix closes the socket normally (code 1000) when a message needs more
  # than the limit to decode. The worker's Phoenix client never reconnects
  # after a normal close, so the worker would stay offline. Close with 1009
  # (message too big), as Cowboy does for a message over `max_frame_size`, so
  # the worker reconnects. The refused message's run is still lost: the worker
  # doesn't resend it, Lightning refuses the run's later events, and the
  # Janitor marks the run lost when it times out.
  @impl Phoenix.Socket.Transport
  def handle_in(message, state) do
    case super(message, state) do
      {:stop, {:shutdown, :max_parse_heap_size} = reason, state} ->
        {:stop, reason, {1009, "message needs too much memory to decode"}, state}

      result ->
        result
    end
  end

  # A Socket handler
  #
  # It's possible to control the websocket connection and
  # assign values that can be accessed by your channel topics.

  ## Channels
  # See the [`Channels guide`](https://hexdocs.pm/phoenix/channels.html)
  # for further details.

  channel "worker:queue", LightningWeb.WorkerChannel
  channel "run:*", LightningWeb.RunChannel

  # Socket params are passed from the client and can
  # be used to verify and authenticate a user. After
  # verification, you can put default assigns into
  # the socket that will be set for all channels, ie
  #
  #     {:ok, assign(socket, :user_id, verified_user_id)}
  #
  # To deny connection, return `:error` or `{:error, term}`. To control the
  # response the client receives in that case, [define an error handler in the
  # websocket
  # configuration](https://hexdocs.pm/phoenix/Phoenix.Endpoint.html#socket/3-websocket-configuration).
  #
  # See `Phoenix.Token` documentation for examples in
  # performing token verification on connect.
  @impl true
  def connect(params, socket, _connect_info) do
    with %{"token" => token} <- params,
         {:ok, claims} <- Workers.verify_worker_token(token) do
      {:ok,
       socket
       |> assign(
         claims: claims,
         token: token,
         worker_version: params["worker_version"],
         api_version: params["api_version"]
       )}
    else
      _ ->
        {:error, :unauthorized}
    end
  end

  # Socket id's are topics that allow you to identify all sockets for a given user:
  #
  #     def id(socket), do: "user_socket:#{socket.assigns.user_id}"
  #
  # Would allow you to broadcast a "disconnect" event and terminate
  # all active sockets and channels for a given user:
  #
  #     Elixir.LightningWeb.Endpoint.broadcast("user_socket:#{user.id}", "disconnect", %{})
  #
  # Returning `nil` makes this socket anonymous.
  @impl true
  def id(_socket), do: nil

  def handle_error(conn, :unauthorized) do
    Plug.Conn.send_resp(conn, 401, "Unauthorized")
  end
end
