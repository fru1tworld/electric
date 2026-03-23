defmodule Electric.Shapes.Consumer.Subqueries do
  @moduledoc false

  alias Electric.Connection.Manager
  alias Electric.Postgres.Lsn
  alias Electric.Postgres.SnapshotQuery
  alias Electric.Replication.Changes
  alias Electric.Replication.Changes.Transaction
  alias Electric.Replication.Eval
  alias Electric.Replication.Eval.Walker
  alias Electric.Shapes.Consumer.Subqueries.Buffering
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue
  alias Electric.Shapes.Consumer.Subqueries.QueryRow
  alias Electric.Shapes.Consumer.Subqueries.Steady
  alias Electric.Shapes.Consumer.Subqueries.StateMachine
  alias Electric.Shapes.DnfPlan
  alias Electric.Shapes.Querying
  alias Electric.Shapes.Shape

  @value_prefix "v:"
  @null_sentinel "NULL"

  @type move_value() :: {term(), term()}
  @type queue_op() :: {:move_in, move_value()} | {:move_out, move_value()}
  @type move_out_control() :: %{headers: %{event: String.t(), patterns: [map()]}}
  @type sm_action() ::
          {:store, [Changes.change() | QueryRow.t()]}
          | {:control, map()}
          | {:truncate, term()}
          | :shutdown
  @type action() ::
          sm_action() | :start_move_in_query | {:flush, term()}

  def value_prefix, do: @value_prefix
  def null_sentinel, do: @null_sentinel

  @spec new(keyword() | map()) :: Steady.t()
  def new(opts) when is_list(opts) or is_map(opts) do
    opts = Map.new(opts)

    stack_id = fetch_opt!(opts, :stack_id)

    %Steady{
      shape: fetch_opt!(opts, :shape),
      stack_id: stack_id,
      shape_handle: fetch_opt!(opts, :shape_handle),
      dnf_plan: fetch_opt!(opts, :dnf_plan),
      views: Map.get(opts, :views, %{}),
      dependency_handle_to_ref: Map.get(opts, :dependency_handle_to_ref, %{}),
      latest_seen_lsn: Map.get(opts, :latest_seen_lsn),
      queue: MoveQueue.new(),
      buffer_max_transactions:
        Map.get(opts, :buffer_max_transactions,
          Electric.Config.default(:subquery_buffer_max_transactions)
        )
    }
  end

  @spec handle_event(StateMachine.t(), term()) ::
          {[action()], StateMachine.t()}
  def handle_event(state, event) do
    {actions, new_state} = StateMachine.handle_event(state, event)
    actions = actions ++ flush_actions(state, new_state, event)
    maybe_start_move_in_query(actions, new_state)
  end

  # Same Buffering state (same move_in_values before and after) → no flush needed
  defp flush_actions(
         %Buffering{move_in_values: move_in_values},
         %Buffering{move_in_values: move_in_values},
         _event
       ),
       do: []

  # Was Buffering, now different (splice happened or new move-in) → flush based on buffered txns
  defp flush_actions(%Buffering{} = prev_state, _new_state, event) do
    buffered_txns =
      case event do
        %Transaction{} = txn -> prev_state.buffered_txns ++ [txn]
        _ -> prev_state.buffered_txns
      end

    case buffered_txns do
      [] -> []
      txns -> [{:flush, txns |> List.last() |> Map.fetch!(:last_log_offset)}]
    end
  end

  # Steady + Transaction → flush with txn offset
  defp flush_actions(_prev_state, _new_state, %Transaction{last_log_offset: last_log_offset}),
    do: [{:flush, last_log_offset}]

  # Everything else → no flush
  defp flush_actions(_prev_state, _new_state, _event), do: []

  defp maybe_start_move_in_query(actions, %Buffering{query_started?: false} = state) do
    {actions ++ [:start_move_in_query], %{state | query_started?: true}}
  end

  defp maybe_start_move_in_query(actions, state), do: {actions, state}

  @spec normalize_global_lsn(Electric.Postgres.Lsn.t() | non_neg_integer()) ::
          Electric.Postgres.Lsn.t()
  def normalize_global_lsn(%Lsn{} = lsn), do: lsn
  def normalize_global_lsn(lsn) when is_integer(lsn), do: Lsn.from_integer(lsn)

  @spec query_move_in_async(pid() | atom(), map(), StateMachine.t(), pid()) :: :ok
  def query_move_in_async(
        supervisor,
        consumer_state,
        %Buffering{} = buffering_state,
        consumer_pid
      ) do
    {where, params} =
      DnfPlan.move_in_where_clause(
        buffering_state.dnf_plan,
        buffering_state.trigger_dep_index,
        Enum.map(buffering_state.move_in_values, &elem(&1, 0)),
        buffering_state.views_before_move,
        consumer_state.shape.where.used_refs
      )

    pool = Manager.pool_name(consumer_state.stack_id, :snapshot)
    stack_id = consumer_state.stack_id
    shape = consumer_state.shape
    shape_handle = consumer_state.shape_handle

    :telemetry.execute([:electric, :subqueries, :move_in_triggered], %{count: 1}, %{
      stack_id: stack_id
    })

    Task.Supervisor.start_child(supervisor, fn ->
      try do
        SnapshotQuery.execute_for_shape(pool, shape_handle, shape,
          stack_id: stack_id,
          query_reason: "move_in_query",
          snapshot_info_fn: fn _, pg_snapshot, _lsn ->
            send(consumer_pid, {:pg_snapshot_known, pg_snapshot})
          end,
          query_fn: fn conn, _pg_snapshot, lsn ->
            rows =
              Querying.query_move_in(conn, stack_id, shape_handle, shape, {where, params},
                dnf_plan: buffering_state.dnf_plan,
                views: buffering_state.views_after_move
              )
              |> Enum.map(fn [key, _tags, json] -> %QueryRow{key: key, json: json} end)

            send(consumer_pid, {:query_move_in_complete, rows, lsn})
          end
        )
      rescue
        error ->
          send(consumer_pid, {:query_move_in_error, error, __STACKTRACE__})
      end
    end)

    :ok
  end

  @spec move_in_tag_structure(Shape.t()) ::
          {list(list(String.t() | {:hash_together, [String.t(), ...]})), map()}
  def move_in_tag_structure(%Shape{} = shape)
      when is_nil(shape.where)
      when shape.shape_dependencies == [],
      do: {[], %{}}

  def move_in_tag_structure(shape) do
    {:ok, {tag_structure, comparison_expressions}} =
      Walker.reduce(
        shape.where.eval,
        fn
          %Eval.Parser.Func{name: "sublink_membership_check", args: [testexpr, sublink_ref]},
          {[current_tag | others], comparison_expressions},
          _ ->
            tags =
              case testexpr do
                %Eval.Parser.Ref{path: [column_name]} ->
                  [[column_name | current_tag] | others]

                %Eval.Parser.RowExpr{elements: elements} ->
                  elements =
                    Enum.map(elements, fn %Eval.Parser.Ref{path: [column_name]} ->
                      column_name
                    end)

                  [[{:hash_together, elements} | current_tag] | others]
              end

            {:ok, {tags, Map.put(comparison_expressions, sublink_ref.path, testexpr)}}

          _, acc, _ ->
            {:ok, acc}
        end,
        {[[]], %{}}
      )

    comparison_expressions
    |> Map.new(fn {path, expr} -> {path, Eval.Expr.wrap_parser_part(expr)} end)
    |> then(&{tag_structure, &1})
  end

  @spec convert_transaction(Transaction.t(), StateMachine.t(), map()) :: [
          Changes.change()
        ]
  def convert_transaction(%Transaction{changes: changes}, %{shape: shape} = state, views) do
    changes
    |> Enum.flat_map(fn change ->
      Shape.convert_change(shape, change,
        stack_id: state.stack_id,
        shape_handle: state.shape_handle,
        extra_refs: {views, views},
        dnf_plan: state.dnf_plan
      )
    end)
    |> mark_last_change()
  end

  @spec validate_dependency_handle!(StateMachine.t(), term()) :: :ok
  def validate_dependency_handle!(%{dependency_handle_to_ref: mapping}, dep_handle) do
    unless Map.has_key?(mapping, dep_handle) do
      raise ArgumentError,
            "unexpected dependency handle #{inspect(dep_handle)}, " <>
              "known: #{inspect(Map.keys(mapping))}"
    end

    :ok
  end

  @spec make_move_out_control_message(StateMachine.t(), non_neg_integer(), [
          move_value()
        ]) ::
          move_out_control()
  def make_move_out_control_message(
        %{dnf_plan: dnf_plan, stack_id: stack_id, shape_handle: shape_handle},
        dep_index,
        values
      ) do
    DnfPlan.make_move_out_broadcast(dnf_plan, dep_index, values, stack_id, shape_handle)
  end

  @spec should_skip_query_row?(
          %{String.t() => pos_integer()},
          SnapshotQuery.pg_snapshot(),
          String.t()
        ) ::
          boolean()
  def should_skip_query_row?(touch_tracker, _snapshot, key)
      when not is_map_key(touch_tracker, key),
      do: false

  def should_skip_query_row?(touch_tracker, snapshot, key) do
    touch_xid = Map.fetch!(touch_tracker, key)
    not Transaction.visible_in_snapshot?(touch_xid, snapshot)
  end

  @spec namespace_value(nil | binary()) :: binary()
  def namespace_value(nil), do: @null_sentinel
  def namespace_value(value), do: @value_prefix <> value

  @spec make_value_hash(binary(), binary(), nil | binary()) :: binary()
  def make_value_hash(stack_id, shape_handle, value) do
    make_value_hash_raw(stack_id, shape_handle, namespace_value(value))
  end

  @spec make_value_hash_raw(binary(), binary(), binary()) :: binary()
  def make_value_hash_raw(stack_id, shape_handle, namespaced_value) do
    :crypto.hash(:md5, "#{stack_id}#{shape_handle}#{namespaced_value}")
    |> Base.encode16(case: :lower)
  end

  defp mark_last_change([]), do: []

  defp mark_last_change(changes) do
    {last, rest} = List.pop_at(changes, -1)
    rest ++ [%{last | last?: true}]
  end

  defp fetch_opt!(opts, key) do
    case Map.fetch(opts, key) do
      {:ok, value} -> value
      :error -> raise ArgumentError, "missing required option #{inspect(key)}"
    end
  end
end
