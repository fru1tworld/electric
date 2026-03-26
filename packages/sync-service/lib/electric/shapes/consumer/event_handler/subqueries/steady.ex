defmodule Electric.Shapes.Consumer.EventHandler.Subqueries.Steady do
  @moduledoc false

  @behaviour Electric.Shapes.Consumer.EventHandler

  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Effect
  alias Electric.Shapes.Consumer.EventHandler.Subqueries.Buffering
  alias Electric.Shapes.Consumer.LogOp
  alias Electric.Shapes.Consumer.Plan
  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue
  alias Electric.Shapes.DnfPlan

  @enforce_keys [:shape, :stack_id, :shape_handle, :dnf_plan, :dependency_handle_to_ref]
  defstruct [
    :shape,
    :stack_id,
    :shape_handle,
    :dnf_plan,
    views: %{},
    dependency_handle_to_ref: %{},
    queue: MoveQueue.new(),
    buffer_max_transactions: 1000
  ]

  @type t() :: %__MODULE__{
          shape: Electric.Shapes.Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t(),
          dnf_plan: DnfPlan.t(),
          views: %{[String.t()] => MapSet.t()},
          dependency_handle_to_ref: %{String.t() => {non_neg_integer(), [String.t()]}},
          queue: MoveQueue.t(),
          buffer_max_transactions: pos_integer()
        }

  @impl true
  def handle_event(state, %Transaction{} = txn) do
    case Subqueries.convert_transaction(txn, state, state.views) do
      {:error, :truncate} ->
        {:stop, {:truncate, txn.xid}}

      {:ok, []} ->
        {:ok, state, %Plan{ack_source_offset: txn.last_log_offset}}

      {:ok, changes} ->
        plan = %Plan{
          log_ops: [%LogOp.AppendChanges{changes: changes, default_xid: txn.xid}],
          ack_source_offset: txn.last_log_offset
        }

        {:ok, state, plan}
    end
  end

  def handle_event(state, {:global_last_seen_lsn, _lsn}) do
    # Straggler message after unsubscribe; ignore.
    {:ok, state, %Plan{}}
  end

  def handle_event(state, {:materializer_changes, dep_handle, payload}) do
    :ok = Subqueries.validate_dependency_handle!(state, dep_handle)
    {dep_index, subquery_ref} = Map.fetch!(state.dependency_handle_to_ref, dep_handle)
    dep_view = Map.get(state.views, subquery_ref, MapSet.new())

    state
    |> Map.update!(:queue, &MoveQueue.enqueue(&1, dep_index, payload, dep_view))
    |> drain_queue(%Plan{})
  end

  def handle_event(_state, {:pg_snapshot_known, _snapshot}) do
    raise ArgumentError, "received {:pg_snapshot_known, snapshot} while no move-in is buffering"
  end

  def handle_event(_state, {:query_move_in_complete, _rows, _move_in_lsn}) do
    raise ArgumentError,
          "received {:query_move_in_complete, rows, move_in_lsn} while no move-in is buffering"
  end

  @spec drain_queue(t(), Plan.t()) ::
          {:ok, t() | Buffering.t(), Plan.t()} | {:stop, term()}
  def drain_queue(%__MODULE__{} = state, %Plan{} = plan) do
    case MoveQueue.pop_next(state.queue) do
      nil ->
        {:ok, state, plan}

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

            # Case A: positive dep move-out — remove from index after broadcast
            plan = %{
              plan
              | log_ops: plan.log_ops ++ [%LogOp.AppendControl{message: broadcast}],
                effects:
                  plan.effects ++
                    [
                      %Effect.RemoveFromSubqueryIndex{
                        dep_index: dep_index,
                        subquery_ref: subquery_ref,
                        values: move_out_values
                      }
                    ]
            }

            drain_queue(next_state, plan)

          :move_in ->
            # Case B: negated dep move-out → Buffering — index update deferred to splice
            buffering =
              Buffering.from_steady(
                state,
                dep_index,
                subquery_ref,
                move_out_values,
                queue,
                :move_out
              )

            plan = %{
              plan
              | effects:
                  plan.effects ++
                    [
                      %Effect.SubscribeGlobalLsn{},
                      %Effect.StartMoveInQuery{}
                    ]
            }

            {:ok, buffering, plan}
        end

      {{:move_in, dep_index, move_in_values}, queue} ->
        subquery_ref = dep_ref_for_index(state, dep_index)
        effect = DnfPlan.effect_for_dependency_move(state.dnf_plan, dep_index, :move_in)

        case effect do
          :move_in ->
            # Case C: positive dep move-in → Buffering — add to index immediately
            buffering =
              Buffering.from_steady(
                state,
                dep_index,
                subquery_ref,
                move_in_values,
                queue,
                :move_in
              )

            plan = %{
              plan
              | effects:
                  plan.effects ++
                    [
                      %Effect.AddToSubqueryIndex{
                        dep_index: dep_index,
                        subquery_ref: subquery_ref,
                        values: move_in_values
                      },
                      %Effect.SubscribeGlobalLsn{},
                      %Effect.StartMoveInQuery{}
                    ]
            }

            {:ok, buffering, plan}

          :move_out ->
            # Case D: negated dep move-in → broadcast — add to index after broadcast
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

            plan = %{
              plan
              | log_ops: plan.log_ops ++ [%LogOp.AppendControl{message: broadcast}],
                effects:
                  plan.effects ++
                    [
                      %Effect.AddToSubqueryIndex{
                        dep_index: dep_index,
                        subquery_ref: subquery_ref,
                        values: move_in_values
                      }
                    ]
            }

            drain_queue(next_state, plan)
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
