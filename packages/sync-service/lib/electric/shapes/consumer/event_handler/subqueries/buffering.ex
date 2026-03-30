defmodule Electric.Shapes.Consumer.EventHandler.Subqueries.Buffering do
  @moduledoc false

  @behaviour Electric.Shapes.Consumer.EventHandler

  alias Electric.Postgres.Lsn
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Effect
  alias Electric.Shapes.Consumer.EventHandler.Subqueries.Steady
  alias Electric.Shapes.Consumer.LogOp
  alias Electric.Shapes.Consumer.Plan
  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue
  alias Electric.Shapes.DnfPlan

  require Logger

  @enforce_keys [
    :shape,
    :stack_id,
    :shape_handle,
    :dnf_plan,
    :trigger_dep_index,
    :trigger_subquery_ref,
    :move_in_values,
    :views_before_move,
    :views_after_move
  ]
  defstruct [
    :shape,
    :stack_id,
    :shape_handle,
    :dnf_plan,
    :trigger_dep_index,
    :trigger_subquery_ref,
    :move_in_values,
    :views_before_move,
    :views_after_move,
    dependency_handle_to_ref: %{},
    snapshot: nil,
    move_in_rows: nil,
    move_in_lsn: nil,
    latest_seen_lsn: nil,
    boundary_txn_count: nil,
    buffered_txns: [],
    queue: MoveQueue.new(),
    buffer_max_transactions: 1000
  ]

  @type t() :: %__MODULE__{
          shape: Electric.Shapes.Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t(),
          dnf_plan: DnfPlan.t(),
          trigger_dep_index: non_neg_integer(),
          trigger_subquery_ref: [String.t()],
          move_in_values: [Subqueries.move_value()],
          views_before_move: %{[String.t()] => MapSet.t()},
          views_after_move: %{[String.t()] => MapSet.t()},
          dependency_handle_to_ref: %{String.t() => {non_neg_integer(), [String.t()]}},
          snapshot: {term(), term(), [term()]} | nil,
          move_in_rows: [term()] | nil,
          move_in_lsn: Lsn.t() | nil,
          latest_seen_lsn: Lsn.t() | nil,
          boundary_txn_count: non_neg_integer() | nil,
          buffered_txns: [Transaction.t()],
          queue: MoveQueue.t(),
          buffer_max_transactions: pos_integer()
        }

  @spec from_steady(
          Steady.t(),
          non_neg_integer(),
          [String.t()],
          [Subqueries.move_value()],
          MoveQueue.t(),
          :move_in | :move_out
        ) :: t()
  def from_steady(
        %Steady{} = state,
        dep_index,
        subquery_ref,
        move_in_values,
        queue,
        dependency_move_kind
      ) do
    views_after =
      Map.update!(
        state.views,
        subquery_ref,
        &apply_dependency_move(&1, move_in_values, dependency_move_kind)
      )

    %__MODULE__{
      shape: state.shape,
      stack_id: state.stack_id,
      shape_handle: state.shape_handle,
      dnf_plan: state.dnf_plan,
      trigger_dep_index: dep_index,
      trigger_subquery_ref: subquery_ref,
      move_in_values: move_in_values,
      views_before_move: state.views,
      views_after_move: views_after,
      dependency_handle_to_ref: state.dependency_handle_to_ref,
      queue: queue,
      buffer_max_transactions: state.buffer_max_transactions
    }
  end

  @impl true
  def handle_event(state, %Transaction{} = txn) do
    next_state =
      state
      |> maybe_buffer_boundary_from_txn(txn)
      |> Map.update!(:buffered_txns, &[txn | &1])

    if length(next_state.buffered_txns) > next_state.buffer_max_transactions do
      {:stop, :buffer_overflow}
    else
      maybe_splice(next_state, txn.last_log_offset)
    end
  end

  def handle_event(state, {:global_last_seen_lsn, lsn}) do
    lsn = Subqueries.normalize_global_lsn(lsn)
    latest_seen_lsn = newer_lsn(state.latest_seen_lsn, lsn)

    state
    |> Map.put(:latest_seen_lsn, latest_seen_lsn)
    |> maybe_buffer_boundary_from_lsn(latest_seen_lsn)
    |> maybe_splice(nil)
  end

  def handle_event(state, {:materializer_changes, dep_handle, payload}) do
    :ok = Subqueries.validate_dependency_handle!(state, dep_handle)
    {dep_index, subquery_ref} = Map.fetch!(state.dependency_handle_to_ref, dep_handle)
    dep_view = Map.get(state.views_after_move, subquery_ref, MapSet.new())

    next_state =
      Map.update!(
        state,
        :queue,
        &MoveQueue.enqueue(&1, dep_index, payload, dep_view)
      )

    {:ok, next_state, %Plan{}}
  end

  def handle_event(%{snapshot: snapshot}, {:pg_snapshot_known, _new_snapshot})
      when not is_nil(snapshot) do
    raise ArgumentError, "received {:pg_snapshot_known, snapshot} more than once for one move-in"
  end

  def handle_event(state, {:pg_snapshot_known, snapshot}) do
    state
    |> Map.put(:snapshot, snapshot)
    |> maybe_buffer_boundary_from_snapshot()
    |> maybe_splice(nil)
  end

  def handle_event(%{move_in_rows: rows}, {:query_move_in_complete, _new_rows, _move_in_lsn})
      when not is_nil(rows) do
    raise ArgumentError,
          "received {:query_move_in_complete, rows, move_in_lsn} more than once for one move-in"
  end

  def handle_event(state, {:query_move_in_complete, rows, move_in_lsn}) do
    state
    |> Map.put(:move_in_rows, rows)
    |> Map.put(:move_in_lsn, move_in_lsn)
    |> maybe_buffer_boundary_from_seen_lsn()
    |> maybe_splice(nil)
  end

  # -- Splice logic --

  defp maybe_splice(state, last_txn_offset) do
    if ready_to_splice?(state) do
      do_splice(state, last_txn_offset)
    else
      ack =
        if last_txn_offset do
          # Buffered txns still need their source offsets acknowledged
          # (the ack will be deferred until splice via the buffered txn offsets)
          nil
        end

      {:ok, state, %Plan{ack_source_offset: ack}}
    end
  end

  defp do_splice(state, _last_txn_offset) do
    {pre_txns, post_txns} =
      state.buffered_txns |> Enum.reverse() |> Enum.split(state.boundary_txn_count)

    move_in_broadcast =
      DnfPlan.make_move_in_broadcast(
        state.dnf_plan,
        state.trigger_dep_index,
        state.move_in_values,
        state.stack_id,
        state.shape_handle
      )

    with {:ok, pre_ops} <- store_op(pre_txns, state, state.views_before_move),
         {:ok, post_ops} <- store_op(post_txns, state, state.views_after_move) do
      log_ops =
        pre_ops ++
          [%LogOp.AppendControl{message: move_in_broadcast}] ++
          move_in_snapshot_op(state.move_in_rows) ++
          post_ops

      # The ack_source_offset should be the last buffered transaction's offset
      # (or the last_txn_offset if there were txns)
      all_txns = pre_txns ++ post_txns

      ack_offset =
        case all_txns do
          [] -> nil
          txns -> txns |> List.last() |> Map.fetch!(:last_log_offset)
        end

      polarity =
        Map.get(state.dnf_plan.dependency_polarities, state.trigger_dep_index, :positive)

      deferred_index_effects =
        case polarity do
          :positive ->
            []

          :negated ->
            [
              %Effect.RemoveFromSubqueryIndex{
                dep_index: state.trigger_dep_index,
                subquery_ref: state.trigger_subquery_ref,
                values: state.move_in_values
              }
            ]
        end

      plan = %Plan{
        log_ops: log_ops,
        effects: deferred_index_effects,
        ack_source_offset: ack_offset
      }

      # Transition back to steady state, then drain any queued moves.
      # If drain_queue starts a new move-in, it will add SubscribeGlobalLsn
      # (and we skip the unsubscribe so we stay subscribed continuously).
      # If it doesn't, we need to unsubscribe.
      case state |> to_steady_state() |> Steady.drain_queue(plan) do
        {:ok, %Steady{} = steady, plan} ->
          # No new move-in started — unsubscribe now
          {:ok, steady, %{plan | effects: [%Effect.UnsubscribeGlobalLsn{} | plan.effects]}}

        other ->
          # New move-in started — stay subscribed, drop the redundant SubscribeGlobalLsn,
          # and carry latest_seen_lsn so the new Buffering can resolve the boundary
          # immediately if the move-in query's LSN matches.
          {:ok, %__MODULE__{} = handler, plan} = other

          {:ok, %{handler | latest_seen_lsn: state.latest_seen_lsn},
           %{plan | effects: Enum.reject(plan.effects, &match?(%Effect.SubscribeGlobalLsn{}, &1))}}
      end
    else
      {:error, {:truncate, xid}} -> {:stop, {:truncate, xid}}
    end
  end

  defp store_op(txns, state, views) do
    Enum.reduce_while(txns, {:ok, []}, fn txn, {:ok, acc} ->
      case Subqueries.convert_transaction(txn, state, views) do
        {:error, :truncate} -> {:halt, {:error, {:truncate, txn.xid}}}
        {:ok, changes} -> {:cont, {:ok, acc ++ changes}}
      end
    end)
    |> case do
      {:error, _} = error -> error
      {:ok, []} -> {:ok, []}
      {:ok, changes} -> {:ok, [%LogOp.AppendChanges{changes: changes}]}
    end
  end

  defp move_in_snapshot_op([]), do: []
  defp move_in_snapshot_op(rows), do: [%LogOp.AppendMoveInSnapshot{rows: rows}]

  defp ready_to_splice?(%__MODULE__{} = state) do
    not is_nil(state.snapshot) and not is_nil(state.move_in_rows) and
      not is_nil(state.boundary_txn_count)
  end

  defp to_steady_state(%__MODULE__{} = state) do
    %Steady{
      shape: state.shape,
      stack_id: state.stack_id,
      shape_handle: state.shape_handle,
      dnf_plan: state.dnf_plan,
      views: state.views_after_move,
      dependency_handle_to_ref: state.dependency_handle_to_ref,
      queue: state.queue,
      buffer_max_transactions: state.buffer_max_transactions
    }
  end

  # -- Boundary computation --

  defp maybe_buffer_boundary_from_txn(%{boundary_txn_count: boundary} = state, _txn)
       when not is_nil(boundary),
       do: state

  defp maybe_buffer_boundary_from_txn(%{snapshot: nil} = state, _txn), do: state

  defp maybe_buffer_boundary_from_txn(state, %Transaction{} = txn) do
    if Transaction.visible_in_snapshot?(txn, state.snapshot) do
      state
    else
      %{state | boundary_txn_count: length(state.buffered_txns)}
    end
  end

  defp maybe_buffer_boundary_from_snapshot(%{boundary_txn_count: boundary} = state)
       when not is_nil(boundary),
       do: state

  defp maybe_buffer_boundary_from_snapshot(%{snapshot: nil} = state), do: state

  defp maybe_buffer_boundary_from_snapshot(state) do
    case state.buffered_txns
         |> Enum.reverse()
         |> Enum.find_index(&(not Transaction.visible_in_snapshot?(&1, state.snapshot))) do
      nil -> state
      index -> %{state | boundary_txn_count: index}
    end
  end

  defp maybe_buffer_boundary_from_lsn(%{boundary_txn_count: boundary} = state, _lsn)
       when not is_nil(boundary),
       do: state

  defp maybe_buffer_boundary_from_lsn(%{move_in_lsn: nil} = state, _lsn), do: state

  defp maybe_buffer_boundary_from_lsn(state, %Lsn{} = lsn) do
    case Lsn.compare(lsn, state.move_in_lsn) do
      :lt -> state
      _ -> %{state | boundary_txn_count: length(state.buffered_txns)}
    end
  end

  defp maybe_buffer_boundary_from_seen_lsn(%{latest_seen_lsn: nil} = state), do: state

  defp maybe_buffer_boundary_from_seen_lsn(state) do
    maybe_buffer_boundary_from_lsn(state, state.latest_seen_lsn)
  end

  defp newer_lsn(nil, %Lsn{} = lsn), do: lsn

  defp newer_lsn(%Lsn{} = current, %Lsn{} = candidate) do
    case Lsn.compare(current, candidate) do
      :lt -> candidate
      _ -> current
    end
  end

  defp apply_dependency_move(subquery_view, move_in_values, :move_in) do
    Enum.reduce(move_in_values, subquery_view, fn {value, _original_value}, view ->
      MapSet.put(view, value)
    end)
  end

  defp apply_dependency_move(subquery_view, move_in_values, :move_out) do
    Enum.reduce(move_in_values, subquery_view, fn {value, _original_value}, view ->
      MapSet.delete(view, value)
    end)
  end
end
