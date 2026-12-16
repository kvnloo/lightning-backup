defmodule Lightning.WorkerDecodeRefusalTest do
  @moduledoc """
  What happens when the worker socket refuses a message from a real worker
  because decoding it would need more memory than
  `WORKER_SOCKET_MAX_DECODE_HEAP_MB` allows (see `LightningWeb.WorkerSocket`).

  The limit is lowered here to 32 MB, Phoenix's default, so a 3.0 MB output
  (sent as a 3.65 MB message) is refused, instead of needing about 9 MB of
  empty objects at the default limit.
  """
  use LightningWeb.ConnCase, async: false

  import Ecto.Query
  import Lightning.AdaptorTestHelpers
  import Lightning.Factories
  import Mox

  alias Lightning.Repo
  alias Lightning.Run
  alias Lightning.Runs
  alias Lightning.Runs.Events
  alias Lightning.Runtime.RuntimeManager
  alias Lightning.WorkOrders
  alias Lightning.Workflows.Snapshot

  setup :set_mox_from_context
  setup :verify_on_exit!

  setup_all do
    Mox.stub_with(Lightning.MockConfig, Lightning.Config.API)
    Mox.stub_with(LightningMock, Lightning.API)

    Mox.stub_with(
      Lightning.Extensions.MockUsageLimiter,
      Lightning.Extensions.UsageLimiter
    )

    previous =
      Application.fetch_env!(:lightning, :worker_socket_max_decode_heap_bytes)

    Application.put_env(
      :lightning,
      :worker_socket_max_decode_heap_bytes,
      32_000_000
    )

    on_exit(fn ->
      Application.put_env(
        :lightning,
        :worker_socket_max_decode_heap_bytes,
        previous
      )
    end)

    opts =
      Application.get_env(:lightning, RuntimeManager)
      |> Keyword.merge(
        name: DecodeRefusalTestRuntimeManager,
        start: true,
        endpoint: LightningWeb.Endpoint,
        log: :debug,
        port: Enum.random(3334..4444),
        worker_secret: Lightning.Config.worker_secret()
      )
      # See Lightning.WorkerLargeOutputTest: a claim lost to a crashed channel
      # between tests would otherwise hold the worker for an hour.
      |> Keyword.update(
        :env,
        [{"WORKER_CLAIM_TIMEOUT_SECONDS", "10"}],
        &[{"WORKER_CLAIM_TIMEOUT_SECONDS", "10"} | &1]
      )

    runtime_manager =
      start_supervised!({RuntimeManager, opts}, restart: :temporary)

    %{uri: LightningWeb.Endpoint.url(), runtime_manager: runtime_manager}
  end

  setup [
    :isolated_adaptors,
    :register_and_log_in_superuser,
    :stub_rate_limiter_ok
  ]

  setup do
    seed_adaptor_package("@openfn/language-common", "3.0.2")
    :ok
  end

  @tag :integration
  @tag timeout: 300_000
  test "a refused message loses only its run; the worker reconnects and runs the next",
       context do
    attach_telemetry()

    # The first step's output is refused; the second step would shrink the
    # state to a few bytes.
    refused =
      start_run!(context, [
        rows_expression(20_000),
        "fn(state => ({ count: state.rows.length }));"
      ])

    # Once the worker has started the first step it is connected, so any
    # connection after that is a reconnection. The socket closes with 1009, so
    # the worker reconnects instead of staying offline, as it did after
    # Phoenix's normal close (1000).
    Events.subscribe(refused)
    assert_receive %Events.StepStarted{}, 60_000
    flush_connections()
    assert_receive :worker_connected, 60_000

    # A run queued now is claimed and succeeds on the same worker.
    next = start_run!(context, [rows_expression(100)])
    Events.subscribe(next)
    await_run_success(next.id, context.runtime_manager)

    # The worker gives up on the refused run without resending the refused
    # message, as it doesn't retry on timeout. Lightning refuses the second
    # step and run:complete, because the second step's input was never saved,
    # so the run can't finish as if nothing were missing.
    topic = "run:#{refused.id}"
    assert_receive {:handled, ^topic, "run:complete"}, 90_000

    refused = Runs.get(refused.id, include: [:steps])
    assert refused.state == :started
    # One step, never finished, with no output: the run wasn't run twice.
    assert [%{output_dataclip_id: nil, exit_reason: nil}] = refused.steps

    # The Janitor marks it lost once its run timeout and grace period pass.
    Repo.update_all(from(r in Run, where: r.id == ^refused.id),
      set: [started_at: DateTime.add(DateTime.utc_now(), -1, :day)]
    )

    Lightning.Janitor.find_and_update_lost()

    assert %{state: :lost, error_type: "LostAfterStart"} =
             Repo.get!(Run, refused.id)
  end

  defp flush_connections do
    receive do
      :worker_connected -> flush_connections()
    after
      0 -> :ok
    end
  end

  defp attach_telemetry do
    test_pid = self()
    id = "worker-decode-refusal-#{inspect(test_pid)}"

    :telemetry.attach_many(
      id,
      [[:phoenix, :socket_connected], [:phoenix, :channel_handled_in]],
      &__MODULE__.handle_telemetry/4,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  @doc false
  def handle_telemetry(
        [:phoenix, :socket_connected],
        _measurements,
        %{user_socket: LightningWeb.WorkerSocket, result: :ok},
        test_pid
      ),
      do: send(test_pid, :worker_connected)

  def handle_telemetry(
        [:phoenix, :channel_handled_in],
        _measurements,
        %{event: event, socket: socket},
        test_pid
      ),
      do: send(test_pid, {:handled, socket.topic, event})

  def handle_telemetry(_event, _measurements, _metadata, _test_pid), do: :ok

  # Runs a workflow of one job per body, in a line, from a webhook.
  defp start_run!(%{uri: uri}, bodies) do
    trigger = build(:trigger, type: :webhook, enabled: true)
    jobs = Enum.map(bodies, &build(:job, body: &1))

    workflow =
      Enum.reduce(
        jobs,
        build(:workflow, project: insert(:project)),
        &with_job(&2, &1)
      )
      |> with_trigger(trigger)
      |> with_edge({trigger, hd(jobs)}, condition_type: :always)
      |> then(fn workflow ->
        jobs
        |> Enum.zip(tl(jobs))
        |> Enum.reduce(workflow, fn pair, workflow ->
          with_edge(workflow, pair, condition_type: :on_job_success)
        end)
      end)
      |> insert()

    Snapshot.create(workflow)

    client =
      Tesla.client(
        [{Tesla.Middleware.BaseUrl, uri}, Tesla.Middleware.JSON],
        {Tesla.Adapter.Finch, name: Lightning.Finch, receive_timeout: 35_000}
      )

    assert %{status: 200, body: %{"work_order_id" => work_order_id}} =
             Tesla.post!(client, "/i/#{trigger.id}", %{"x" => 1})

    assert %{runs: [run]} = WorkOrders.get(work_order_id, include: [:runs])
    run
  end

  defp rows_expression(rows) do
    """
    fn(state => {
      const rows = [];
      for (let i = 0; i < #{rows}; i++) {
        rows.push({
          id: i,
          patient_id: 'P-' + (100000 + i),
          name: 'Person ' + i,
          age: i % 90,
          weight: 60.5 + (i % 30),
          visit: { date: '2026-12-14', facility: 'F-' + (i % 500) },
          tags: ['a', 'b', 'c'],
        });
      }
      return { ...state, rows };
    });
    """
  end

  @failure_states Run.final_states() -- [:success]

  defp await_run_success(run_id, runtime_manager) do
    ref = Process.monitor(runtime_manager)

    receive do
      %Events.RunUpdated{run: %{id: ^run_id, state: :success}} ->
        Process.demonitor(ref, [:flush])

      %Events.RunUpdated{run: %{id: ^run_id, state: state}}
      when state in @failure_states ->
        Process.demonitor(ref, [:flush])
        flunk("run #{run_id} finished with state #{state}")

      {:DOWN, ^ref, :process, _pid, reason} ->
        flunk("runtime manager exited: #{inspect(reason)}")
    after
      90_000 ->
        Process.demonitor(ref, [:flush])

        flunk(
          "run #{run_id} did not finish within 90s; it is " <>
            "#{inspect(Runs.get(run_id).state)}"
        )
    end
  end
end
