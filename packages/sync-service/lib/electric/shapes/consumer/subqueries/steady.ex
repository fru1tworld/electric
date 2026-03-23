defmodule Electric.Shapes.Consumer.Subqueries.Steady do
  @moduledoc false

  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.Buffering
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue
  alias Electric.Shapes.Consumer.Subqueries.StateMachine
  alias Electric.Shapes.DnfPlan

  @enforce_keys [:shape, :stack_id, :shape_handle, :dnf_plan, :dependency_handle_to_ref]
  defstruct [
    :shape,
    :stack_id,
    :shape_handle,
    :dnf_plan,
    views: %{},
    dependency_handle_to_ref: %{},
    latest_seen_lsn: nil,
    queue: MoveQueue.new(),
    buffer_max_transactions: 1000
  ]

  @type t() :: %__MODULE__{
          shape: Electric.Shapes.Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t(),
          dnf_plan: Electric.Shapes.DnfPlan.t(),
          views: %{[String.t()] => MapSet.t()},
          dependency_handle_to_ref: %{String.t() => {non_neg_integer(), [String.t()]}},
          latest_seen_lsn: Electric.Postgres.Lsn.t() | nil,
          queue: MoveQueue.t(),
          buffer_max_transactions: pos_integer()
        }

  @spec drain_queue(t(), [Subqueries.sm_action()]) ::
          {[Subqueries.sm_action()], StateMachine.t()}
  def drain_queue(%__MODULE__{} = state, actions \\ []) do
    case MoveQueue.pop_next(state.queue) do
      nil ->
        {actions, state}

      {{:move_out, dep_index, move_out_values}, queue} ->
        subquery_ref = dep_ref_for_index(state, dep_index)
        effect = DnfPlan.effect_for_dependency_move(state.dnf_plan, dep_index, :move_out)

        case effect do
          :move_out ->
            next_state = %{
              state
              | queue: queue,
                views:
                  Map.update!(state.views, subquery_ref, &remove_move_values(&1, move_out_values))
            }

            broadcast =
              DnfPlan.make_move_out_broadcast(
                state.dnf_plan,
                dep_index,
                move_out_values,
                state.stack_id,
                state.shape_handle
              )

            drain_queue(next_state, actions ++ [{:control, broadcast}])

          :move_in ->
            {actions,
             Buffering.from_steady(
               state,
               dep_index,
               subquery_ref,
               move_out_values,
               queue,
               :move_out
             )}
        end

      {{:move_in, dep_index, move_in_values}, queue} ->
        subquery_ref = dep_ref_for_index(state, dep_index)
        effect = DnfPlan.effect_for_dependency_move(state.dnf_plan, dep_index, :move_in)

        case effect do
          :move_in ->
            {actions,
             Buffering.from_steady(
               state,
               dep_index,
               subquery_ref,
               move_in_values,
               queue,
               :move_in
             )}

          :move_out ->
            next_state = %{
              state
              | queue: queue,
                views:
                  Map.update!(state.views, subquery_ref, &add_move_values(&1, move_in_values))
            }

            broadcast =
              DnfPlan.make_move_out_broadcast(
                state.dnf_plan,
                dep_index,
                move_in_values,
                state.stack_id,
                state.shape_handle
              )

            drain_queue(next_state, actions ++ [{:control, broadcast}])
        end
    end
  end

  defp dep_ref_for_index(%{dependency_handle_to_ref: mapping}, dep_index) do
    case Enum.find(mapping, fn {_handle, {idx, _ref}} -> idx == dep_index end) do
      {_handle, {_idx, ref}} -> ref
      nil -> raise ArgumentError, "no dependency found for index #{dep_index}"
    end
  end

  defp remove_move_values(subquery_view, move_values) do
    Enum.reduce(move_values, subquery_view, fn {value, _original_value}, view ->
      MapSet.delete(view, value)
    end)
  end

  defp add_move_values(subquery_view, move_values) do
    Enum.reduce(move_values, subquery_view, fn {value, _original_value}, view ->
      MapSet.put(view, value)
    end)
  end
end

defimpl Electric.Shapes.Consumer.Subqueries.StateMachine,
  for: Electric.Shapes.Consumer.Subqueries.Steady do
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue
  alias Electric.Shapes.Consumer.Subqueries.Steady

  def handle_event(state, %Transaction{} = txn) do
    case Subqueries.convert_transaction(txn, state, state.views) do
      [] -> {[], state}
      changes -> {[{:store, changes}], state}
    end
  end

  def handle_event(state, {:global_last_seen_lsn, lsn}) do
    {[], %{state | latest_seen_lsn: Subqueries.normalize_global_lsn(lsn)}}
  end

  def handle_event(state, {:materializer_changes, dep_handle, payload}) do
    :ok = Subqueries.validate_dependency_handle!(state, dep_handle)
    {dep_index, subquery_ref} = Map.fetch!(state.dependency_handle_to_ref, dep_handle)
    dep_view = Map.get(state.views, subquery_ref, MapSet.new())

    state
    |> Map.update!(:queue, &MoveQueue.enqueue(&1, dep_index, payload, dep_view))
    |> Steady.drain_queue()
  end

  def handle_event(_state, {:pg_snapshot_known, _snapshot}) do
    raise ArgumentError, "received {:pg_snapshot_known, snapshot} while no move-in is buffering"
  end

  def handle_event(_state, {:query_move_in_complete, _rows, _move_in_lsn}) do
    raise ArgumentError,
          "received {:query_move_in_complete, rows, move_in_lsn} while no move-in is buffering"
  end
end
