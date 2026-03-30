defmodule Electric.Shapes.Consumer.PlanExecutor do
  @moduledoc false

  alias Electric.Shapes.Consumer.Effect
  alias Electric.Shapes.Consumer.LogOp
  alias Electric.Shapes.Consumer.Plan
  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.QueryRow
  alias Electric.Shapes.Filter.SubqueryIndex
  alias Electric.LogItems
  alias Electric.Replication.LogOffset
  alias Electric.ShapeCache
  alias Electric.Shapes.Shape

  require Logger

  @type execution_result() :: %{
          state: term(),
          num_changes: non_neg_integer(),
          total_size: non_neg_integer(),
          latest_written: LogOffset.t() | nil
        }

  @spec execute(Plan.t(), term(), keyword()) :: execution_result()
  def execute(%Plan{} = plan, state, _opts \\ []) do
    acc = %{state: state, num_changes: 0, total_size: 0, latest_written: nil}

    acc =
      Enum.reduce(plan.log_ops, acc, fn log_op, acc ->
        execute_log_op(log_op, acc)
      end)

    acc =
      Enum.reduce(plan.effects, acc, fn effect, acc ->
        execute_effect(effect, acc)
      end)

    apply_ack(acc, plan.ack_source_offset)
  end

  # -- Log ops --

  defp execute_log_op(%LogOp.AppendChanges{changes: [], default_xid: _}, acc), do: acc

  defp execute_log_op(%LogOp.AppendChanges{changes: changes, default_xid: xid}, acc) do
    state = acc.state

    {lines, total_size, state} =
      Enum.reduce(changes, {[], 0, state}, fn change, {lines, size, state} ->
        {new_lines, line_size} = change_to_log_lines(change, xid, state.shape)
        last_offset = new_lines |> List.last() |> elem(0)
        {lines ++ new_lines, size + line_size, %{state | latest_offset: last_offset}}
      end)

    writer = ShapeCache.Storage.append_to_log!(lines, state.writer)
    state = %{state | writer: writer}

    %{
      acc
      | state: state,
        num_changes: acc.num_changes + length(lines),
        total_size: acc.total_size + total_size,
        latest_written: state.latest_offset
    }
  end

  defp execute_log_op(%LogOp.AppendControl{message: message}, acc) do
    state = acc.state
    encoded = Jason.encode!(message)

    {{_, offset}, writer} =
      ShapeCache.Storage.append_control_message!(encoded, state.writer)

    state = %{state | writer: writer, latest_offset: offset}

    %{
      acc
      | state: state,
        num_changes: acc.num_changes + 1,
        total_size: acc.total_size + byte_size(encoded)
    }
  end

  defp execute_log_op(%LogOp.AppendMoveInSnapshot{rows: []}, acc), do: acc

  defp execute_log_op(%LogOp.AppendMoveInSnapshot{rows: rows}, acc) do
    state = acc.state

    {lines, total_size, state} =
      Enum.reduce(rows, {[], 0, state}, fn %QueryRow{key: key, json: json},
                                           {lines, size, state} ->
        json = IO.iodata_to_binary(json)
        offset = LogOffset.increment(state.latest_offset)
        line = {offset, key, :insert, json}
        {lines ++ [line], size + byte_size(json), %{state | latest_offset: offset}}
      end)

    writer = ShapeCache.Storage.append_to_log!(lines, state.writer)
    state = %{state | writer: writer}

    # Append the trailing snapshot-end control message
    snapshot_end = Jason.encode!(%{headers: %{control: "snapshot-end"}})

    {{_, offset}, writer} =
      ShapeCache.Storage.append_control_message!(snapshot_end, state.writer)

    state = %{state | writer: writer, latest_offset: offset}

    %{
      acc
      | state: state,
        num_changes: acc.num_changes + length(lines) + 1,
        total_size: acc.total_size + total_size + byte_size(snapshot_end),
        latest_written: state.latest_offset
    }
  end

  # -- Effects --

  defp execute_effect(%Effect.StartMoveInQuery{}, acc) do
    state = acc.state
    supervisor = Electric.ProcessRegistry.name(state.stack_id, Electric.StackTaskSupervisor)
    Subqueries.query_move_in_async(supervisor, state, state.event_handler, self())
    acc
  end

  defp execute_effect(%Effect.SubscribeGlobalLsn{}, acc) do
    {:ok, _} = Electric.LsnTracker.subscribe_to_global_lsn_updates(acc.state.stack_id)

    acc
  end

  defp execute_effect(%Effect.UnsubscribeGlobalLsn{}, acc) do
    :ok = Electric.LsnTracker.unsubscribe_from_global_lsn_updates(acc.state.stack_id)
    acc
  end

  defp execute_effect(%Effect.AddToSubqueryIndex{} = effect, acc) do
    update_subquery_index(acc, effect.dep_index, effect.subquery_ref, effect.values, :add)
  end

  defp execute_effect(%Effect.RemoveFromSubqueryIndex{} = effect, acc) do
    update_subquery_index(acc, effect.dep_index, effect.subquery_ref, effect.values, :remove)
  end

  defp update_subquery_index(acc, dep_index, subquery_ref, values, op) do
    state = acc.state
    index = SubqueryIndex.for_stack(state.stack_id)
    fun = if op == :add, do: &SubqueryIndex.add_value/6, else: &SubqueryIndex.remove_value/6

    for {value, _original} <- values do
      fun.(index, state.shape_handle, state.shape.root_table, subquery_ref, dep_index, value)
    end

    acc
  end

  # -- Ack --

  defp apply_ack(acc, nil), do: acc

  defp apply_ack(acc, source_offset) do
    state = acc.state

    state =
      if acc.latest_written do
        %{
          state
          | txn_offset_mapping: state.txn_offset_mapping ++ [{acc.latest_written, source_offset}]
        }
      else
        consider_flushed(state, source_offset)
      end

    %{acc | state: state}
  end

  defp consider_flushed(state, log_offset) do
    alias Electric.Replication.ShapeLogCollector

    if state.txn_offset_mapping == [] do
      ShapeLogCollector.notify_flushed(state.stack_id, state.shape_handle, log_offset)
      state
    else
      new_boundary = log_offset

      {head, tail} =
        Enum.split_while(
          state.txn_offset_mapping,
          &(LogOffset.compare(elem(&1, 1), new_boundary) == :lt)
        )

      case Enum.reverse(head) do
        [] ->
          state

        [{offset, _} | rest] ->
          %{state | txn_offset_mapping: Enum.reverse([{offset, new_boundary} | rest], tail)}
      end
    end
  end

  defp change_to_log_lines(change, xid, shape) do
    lines =
      change
      |> LogItems.from_change(
        xid,
        Shape.pk(shape, change.relation),
        shape.replica
      )
      |> Enum.map(fn {offset, %{key: key} = log_item} ->
        {offset, key, log_item.headers.operation, Jason.encode!(log_item)}
      end)

    size = Enum.reduce(lines, 0, fn {_, _, _, json}, acc -> acc + byte_size(json) end)
    {lines, size}
  end
end
