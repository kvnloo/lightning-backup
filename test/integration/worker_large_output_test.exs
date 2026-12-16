defmodule Lightning.WorkerLargeOutputTest do
  @moduledoc """
  A real worker sends each step's output to Lightning over the worker socket,
  as an escaped JSON string by default or as JSON with
  `WORKER_NO_STRINGIFY_STATE`, and always sends a run's final state as JSON.
  Decoding a message can need many times its size in memory, which Phoenix
  caps per socket with `:max_parse_heap_size` (see `LightningWeb.WorkerSocket`).
  At Phoenix's default cap, a 3.0 MB output closed the socket and the run never
  finished.

  Each test runs once per state form. `LightningWeb.WorkerSocketDecodeTest`
  covers more shapes without a worker, and `Lightning.WorkerDecodeRefusalTest`
  covers a refused message.
  """
  use LightningWeb.ConnCase,
    async: false,
    parameterize: [
      # 59,000 rows: 8.9 MB of output, sent as a 10.8 MB string message, just
      # under the endpoint's 11 MB max_frame_size.
      %{
        state_form: :string,
        near_limit_rows: 59_000,
        near_limit_bytes: 8_800_000
      },
      # 69,000 rows: 10.4 MB of output, just under the worker's own 10 MiB
      # payload limit, sent as a 10.4 MB JSON message.
      %{state_form: :json, near_limit_rows: 69_000, near_limit_bytes: 10_400_000}
    ]

  import Ecto.Query
  import Lightning.AdaptorTestHelpers
  import Lightning.Factories
  import Mox

  alias Lightning.Invocation.Dataclip
  alias Lightning.Repo
  alias Lightning.Runs
  alias Lightning.Runs.Events
  alias Lightning.Runtime.RuntimeManager
  alias Lightning.WorkOrders
  alias Lightning.Workflows.Snapshot

  setup :set_mox_from_context
  setup :verify_on_exit!

  setup_all %{state_form: state_form} do
    Mox.stub_with(Lightning.MockConfig, Lightning.Config.API)
    Mox.stub_with(LightningMock, Lightning.API)

    Mox.stub_with(
      Lightning.Extensions.MockUsageLimiter,
      Lightning.Extensions.UsageLimiter
    )

    # A claim the worker sends between two tests reaches Lightning when no
    # test owns the config mocks, so the channel crashes and the worker waits
    # for the claim's reply until its claim timeout, an hour by default. Ten
    # seconds lets it carry on into the next test.
    worker_env =
      [{"WORKER_CLAIM_TIMEOUT_SECONDS", "10"}] ++
        if state_form == :json,
          do: [{"WORKER_NO_STRINGIFY_STATE", "true"}],
          else: []

    opts =
      Application.get_env(:lightning, RuntimeManager)
      |> Keyword.merge(
        name: :"LargeOutputTestRuntimeManager.#{state_form}",
        start: true,
        endpoint: LightningWeb.Endpoint,
        log: :debug,
        port: Enum.random(3334..4444),
        worker_secret: Lightning.Config.worker_secret()
      )
      |> Keyword.update(:env, worker_env, &(&1 ++ worker_env))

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
    seed_adaptor_package(
      "@openfn/language-common",
      "3.0.2"
    )

    # Reports the form each step:complete carried its output in, so each test
    # checks the worker really used the state form it is parameterized with.
    test_pid = self()
    id = "large-output-#{inspect(test_pid)}"

    :telemetry.attach(
      id,
      [:phoenix, :channel_handled_in],
      &__MODULE__.report_output_form/4,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  @doc false
  def report_output_form(
        _event,
        _measurements,
        %{event: "step:complete", params: %{"output_dataclip" => output}},
        test_pid
      ) do
    send(
      test_pid,
      {:output_form, if(is_binary(output), do: :string, else: :json)}
    )
  end

  def report_output_form(_event, _measurements, _metadata, _test_pid), do: :ok

  # 20,000 rows: 3.0 MB of output; as a string, a 3.65 MB message.
  @tag :integration
  @tag timeout: 300_000
  test "a 3.0 MB output is saved and the next run succeeds", context do
    assert [output] = run!(context, [rows_expression(20_000)])
    assert length(output["rows"]) == 20_000
    assert byte_size(Jason.encode!(output)) > 2_900_000

    assert [small] = run!(context, [rows_expression(100)])
    assert length(small["rows"]) == 100
  end

  @tag :integration
  @tag timeout: 300_000
  test "an output just under the message limit is saved and the next run succeeds",
       %{near_limit_rows: rows, near_limit_bytes: bytes} = context do
    assert [output] = run!(context, [rows_expression(rows)])
    assert length(output["rows"]) == rows
    assert byte_size(Jason.encode!(output)) > bytes

    assert [small] = run!(context, [rows_expression(100)])
    assert length(small["rows"]) == 100
  end

  # Three steps each add 15,000 rows to the state, to 6.7 MB, keeping the
  # webhook's body under "data".
  @tag :integration
  @tag timeout: 300_000
  test "state growing over three steps is saved at each step", context do
    body = %{"batch" => "B-1", "items" => Enum.map(1..2_000, &%{"n" => &1})}

    assert [first, second, third] =
             run!(
               context,
               List.duplicate(append_rows_expression(15_000), 3),
               body
             )

    for {output, rows} <- [{first, 15_000}, {second, 30_000}, {third, 45_000}] do
      assert length(output["rows"]) == rows
      assert List.last(output["rows"])["id"] == rows - 1
      assert output["data"] == body
    end

    assert byte_size(Jason.encode!(third)) > 6_500_000
  end

  # Runs a workflow of one job per expression, in a line, from a webhook
  # posted `body`. Waits for the run to succeed, checks the webhook's body
  # was saved as its input and that each step's input is the previous step's
  # output, and returns each step's saved output in order.
  defp run!(
         %{uri: uri, runtime_manager: runtime_manager, state_form: state_form},
         expressions,
         body \\ %{"x" => 1}
       ) do
    trigger = build(:trigger, type: :webhook, enabled: true)
    jobs = Enum.map(expressions, &build(:job, body: &1))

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
             Tesla.post!(client, "/i/#{trigger.id}", body)

    assert %{runs: [run], dataclip_id: input_id} =
             WorkOrders.get(work_order_id, include: [:runs])

    assert {:http_request, ^body} =
             from(d in Dataclip,
               where: d.id == ^input_id,
               select: {d.type, d.body}
             )
             |> Repo.one!()

    Events.subscribe(run)
    await_run_success(run.id, runtime_manager)

    for _job <- jobs, do: assert_received({:output_form, ^state_form})

    run = Runs.get(run.id, include: [:steps])
    steps = Enum.sort_by(run.steps, & &1.started_at, DateTime)
    assert length(steps) == length(jobs)
    assert Enum.map(steps, & &1.job_id) == Enum.map(jobs, & &1.id)

    output_ids = Enum.map(steps, & &1.output_dataclip_id)
    assert Enum.all?(output_ids), "a step's output was not saved"

    assert Enum.map(steps, & &1.input_dataclip_id) ==
             [input_id | Enum.drop(output_ids, -1)]

    assert run.final_dataclip_id

    bodies =
      from(d in Dataclip, where: d.id in ^output_ids, select: {d.id, d.body})
      |> Repo.all()
      |> Map.new()

    # The final state, sent as JSON in run:complete, is the last output.
    assert run.final_dataclip_id == List.last(output_ids) or
             from(d in Dataclip,
               where: d.id == ^run.final_dataclip_id,
               select: d.body
             )
             |> Repo.one!() == bodies[List.last(output_ids)]

    Enum.map(output_ids, &Map.fetch!(bodies, &1))
  end

  defp rows_expression(rows) do
    """
    fn(state => {
      const rows = [];
      for (let i = 0; i < #{rows}; i++) {
        rows.push(row(i));
      }
      return { ...state, rows };
    });
    #{row_function()}
    """
  end

  defp append_rows_expression(rows) do
    """
    fn(state => {
      const rows = state.rows || [];
      const start = rows.length;
      for (let i = start; i < start + #{rows}; i++) {
        rows.push(row(i));
      }
      return { ...state, rows };
    });
    #{row_function()}
    """
  end

  defp row_function do
    """
    function row(i) {
      return {
        id: i,
        patient_id: 'P-' + (100000 + i),
        name: 'Person ' + i,
        age: i % 90,
        weight: 60.5 + (i % 30),
        visit: { date: '2026-12-14', facility: 'F-' + (i % 500) },
        tags: ['a', 'b', 'c'],
      };
    }
    """
  end

  @failure_states Lightning.Run.final_states() -- [:success]

  # A closed socket leaves the run `started`, so a bounded wait turns that
  # into a failure instead of a hang.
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
