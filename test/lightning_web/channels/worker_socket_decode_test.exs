defmodule LightningWeb.WorkerSocketDecodeTest do
  @moduledoc """
  How large a message the worker socket decodes, through the socket's own
  `Phoenix.Socket.Transport` callbacks and the endpoint's websocket options.

  Decoding a large message can need many times its size in memory, so Phoenix
  decodes it in a process whose heap is capped by `:max_parse_heap_size`, and
  closes the socket when that isn't enough (see `LightningWeb.WorkerSocket`).
  Each message here is sent to a topic the socket hasn't joined: a reply of
  "unmatched topic" shows it was decoded.

  Not async: each test decodes messages of up to 11 MB, which briefly needs
  hundreds of MB.
  """
  use LightningWeb.ChannelCase, async: false

  import Lightning.Factories
  import Lightning.TokenHelpers
  import Mox

  alias Lightning.Accounts
  alias LightningWeb.UserSocket
  alias LightningWeb.WorkerSocket

  test "decodes a 3.65 MB step:complete message, which the user socket refuses" do
    # 3.0 MB of output, sent as an escaped string in a 3.65 MB message.
    message = step_complete(%{"rows" => records(20_000)}, :string)
    assert byte_size(message) > 3_600_000

    assert decoded?(WorkerSocket, worker_params(), message)

    # The user socket keeps Phoenix's default decode limit. (On /socket,
    # Cowboy's 1 MB max_frame_size would refuse this message first.)
    user = insert(:user)

    token =
      Phoenix.Token.encrypt(
        @endpoint,
        "user socket",
        Accounts.generate_user_session_token(user)
      )

    refute decoded?(UserSocket, %{"token" => token, "vsn" => "2.0.0"}, message)

    # So does the LiveView socket. (On /live, too, Cowboy's 1 MB max_frame_size
    # would refuse this message first.)
    refute decoded?(Phoenix.LiveView.Socket, %{"vsn" => "2.0.0"}, message)
  end

  test "takes its limit from Lightning.Config each time a worker connects" do
    message = step_complete(%{"rows" => records(20_000)}, :string)

    # Phoenix's default, 32 MB.
    stub(Lightning.MockConfig, :worker_socket_max_parse_heap_size, fn ->
      4_000_000
    end)

    refute decoded?(WorkerSocket, worker_params(), message)

    stub(Lightning.MockConfig, :worker_socket_max_parse_heap_size, fn ->
      Lightning.Config.API.worker_socket_max_parse_heap_size()
    end)

    assert decoded?(WorkerSocket, worker_params(), message)
  end

  # Rows of short strings sent as a string (the worker's default) needed the
  # most memory of the realistic shapes measured: about 56,000,000 words just
  # under the frame limit. Outputs sent as JSON need less; the real-worker test
  # in test/integration/worker_large_output_test.exs sends one in every
  # run:complete.
  test "decodes the costliest realistic message the endpoint accepts" do
    message = step_complete(%{"rows" => csv_rows(173_453)}, :string)

    assert byte_size(message) in 10_900_000..max_frame_size()
    assert decoded?(WorkerSocket, worker_params(), message)
  end

  test "closes the socket when a message needs more than the limit to decode" do
    # 10.8 MB of empty objects needs about 81,000,000 words. If decoding them
    # gets cheaper, this needs a denser message, not a lower limit.
    message =
      step_complete(%{"rows" => List.duplicate(%{}, 3_600_000)}, :json)

    assert byte_size(message) < max_frame_size()
    refute decoded?(WorkerSocket, worker_params(), message)
  end

  defp worker_params, do: %{"token" => ws_worker_token(), "vsn" => "2.0.0"}

  # Connects `handler` as the endpoint's websocket transport would, sends it
  # `message`, and says whether it was decoded (true) or the socket closed
  # because decoding needed more than `:max_parse_heap_size` (false). The worker
  # socket closes with code 1009, so the worker reconnects; other sockets keep
  # Phoenix's normal close.
  defp decoded?(handler, params, message) do
    {:ok, state} =
      handler.connect(%{
        endpoint: @endpoint,
        transport: :websocket,
        options: websocket_options(handler),
        params: params,
        connect_info: %{}
      })

    {:ok, state} = handler.init(state)

    case handler.handle_in({message, opcode: :text}, state) do
      {:reply, :error, {:text, reply}, _state} ->
        assert IO.iodata_to_binary(reply) =~ "unmatched topic"
        true

      {:stop, {:shutdown, :max_parse_heap_size}, {1009, reason}, _state}
      when handler == WorkerSocket ->
        assert reason =~ "too much memory"
        false

      {:stop, {:shutdown, :max_parse_heap_size}, _state}
      when handler != WorkerSocket ->
        false
    end
  end

  defp websocket_options(handler) do
    {_path, ^handler, opts} =
      Enum.find(@endpoint.__sockets__(), &match?({_, ^handler, _}, &1))

    Phoenix.Socket.Transport.load_config(
      Keyword.fetch!(opts, :websocket),
      Phoenix.Transports.WebSocket
    )
  end

  defp max_frame_size,
    do: Keyword.fetch!(websocket_options(WorkerSocket), :max_frame_size)

  # A step:complete as a worker sends it: the output as an escaped JSON string
  # (the default) or as JSON (`--no-stringify-state`).
  defp step_complete(output, form) do
    output = if form == :string, do: Jason.encode!(output), else: output

    Jason.encode!([
      "1",
      "2",
      "run:not-joined",
      "step:complete",
      %{
        "step_id" => "s",
        "job_id" => "j",
        "reason" => "success",
        "output_dataclip" => output
      }
    ])
  end

  defp records(count) do
    for i <- 0..(count - 1) do
      %{
        id: i,
        patient_id: "P-#{100_000 + i}",
        name: "Person #{i}",
        age: rem(i, 90),
        weight: 60.5 + rem(i, 30),
        visit: %{date: "2026-12-14", facility: "F-#{rem(i, 500)}"},
        tags: ["a", "b", "c"]
      }
    end
  end

  defp csv_rows(count) do
    for i <- 0..(count - 1),
        do: ["#{i}", "A", "B", "2026-12-14", "#{rem(i, 7)}", "x", "y", "z"]
  end
end
