defmodule Electric.Shapes.Consumer.Subqueries.Buffering do
  @moduledoc false

  alias Electric.Postgres.Lsn
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue
  alias Electric.Shapes.Consumer.Subqueries.Steady
  alias Electric.Shapes.DnfPlan

  @enforce_keys [
    :shape,
    :stack_id,
    :shape_handle,
    :dnf_plan,
    :trigger_dep_index,
    :move_in_values,
    :views_before_move,
    :views_after_move,
    :latest_seen_lsn
  ]
  defstruct [
    :shape,
    :stack_id,
    :shape_handle,
    :dnf_plan,
    :trigger_dep_index,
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
    query_started?: false,
    buffer_max_transactions: 1000
  ]

  @type t() :: %__MODULE__{
          shape: Electric.Shapes.Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t(),
          dnf_plan: Electric.Shapes.DnfPlan.t(),
          trigger_dep_index: non_neg_integer(),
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
          query_started?: boolean(),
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
      move_in_values: move_in_values,
      views_before_move: state.views,
      views_after_move: views_after,
      dependency_handle_to_ref: state.dependency_handle_to_ref,
      latest_seen_lsn: state.latest_seen_lsn,
      queue: queue,
      buffer_max_transactions: state.buffer_max_transactions
    }
  end

  @spec maybe_buffer_boundary_from_txn(t(), Transaction.t()) :: t()
  def maybe_buffer_boundary_from_txn(%__MODULE__{boundary_txn_count: boundary} = state, _txn)
      when not is_nil(boundary),
      do: state

  def maybe_buffer_boundary_from_txn(%__MODULE__{snapshot: nil} = state, _txn), do: state

  def maybe_buffer_boundary_from_txn(%__MODULE__{} = state, %Transaction{} = txn) do
    if Transaction.visible_in_snapshot?(txn, state.snapshot) do
      state
    else
      %{state | boundary_txn_count: length(state.buffered_txns)}
    end
  end

  @spec maybe_buffer_boundary_from_snapshot(t()) :: t()
  def maybe_buffer_boundary_from_snapshot(%__MODULE__{boundary_txn_count: boundary} = state)
      when not is_nil(boundary),
      do: state

  def maybe_buffer_boundary_from_snapshot(%__MODULE__{snapshot: nil} = state), do: state

  def maybe_buffer_boundary_from_snapshot(%__MODULE__{} = state) do
    case state.buffered_txns
         |> Enum.reverse()
         |> Enum.find_index(&(not Transaction.visible_in_snapshot?(&1, state.snapshot))) do
      nil -> state
      index -> %{state | boundary_txn_count: index}
    end
  end

  @spec maybe_buffer_boundary_from_lsn(t(), Lsn.t()) :: t()
  def maybe_buffer_boundary_from_lsn(%__MODULE__{boundary_txn_count: boundary} = state, _lsn)
      when not is_nil(boundary),
      do: state

  def maybe_buffer_boundary_from_lsn(%__MODULE__{move_in_lsn: nil} = state, _lsn), do: state

  def maybe_buffer_boundary_from_lsn(%__MODULE__{} = state, %Lsn{} = lsn) do
    case Lsn.compare(lsn, state.move_in_lsn) do
      :lt -> state
      _ -> %{state | boundary_txn_count: length(state.buffered_txns)}
    end
  end

  @spec maybe_buffer_boundary_from_seen_lsn(t()) :: t()
  def maybe_buffer_boundary_from_seen_lsn(%__MODULE__{latest_seen_lsn: nil} = state), do: state

  def maybe_buffer_boundary_from_seen_lsn(%__MODULE__{} = state) do
    maybe_buffer_boundary_from_lsn(state, state.latest_seen_lsn)
  end

  @spec maybe_splice(t()) :: {[Subqueries.sm_action()], Subqueries.StateMachine.t()}
  def maybe_splice(%__MODULE__{} = state) do
    if ready_to_splice?(state) do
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

      actions =
        store_action(pre_txns, state, state.views_before_move) ++
          [{:control, move_in_broadcast}] ++
          store_rows_action(state.move_in_rows) ++
          [{:control, snapshot_end_control_message()}] ++
          store_action(post_txns, state, state.views_after_move)

      state
      |> to_steady_state()
      |> Steady.drain_queue(actions)
    else
      {[], state}
    end
  end

  defp store_action(txns, state, views) do
    case Enum.flat_map(txns, &Subqueries.convert_transaction(&1, state, views)) do
      [] -> []
      changes -> [{:store, changes}]
    end
  end

  defp store_rows_action([]), do: []
  defp store_rows_action(rows), do: [{:store, rows}]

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
      latest_seen_lsn: state.latest_seen_lsn,
      queue: state.queue,
      buffer_max_transactions: state.buffer_max_transactions
    }
  end

  defp snapshot_end_control_message do
    %{headers: %{control: "snapshot-end"}}
  end

  defp apply_dependency_move(subquery_view, move_in_values, :move_in) do
    add_move_in_values(subquery_view, move_in_values)
  end

  defp apply_dependency_move(subquery_view, move_in_values, :move_out) do
    remove_move_values(subquery_view, move_in_values)
  end

  defp add_move_in_values(subquery_view, move_in_values) do
    Enum.reduce(move_in_values, subquery_view, fn {value, _original_value}, view ->
      MapSet.put(view, value)
    end)
  end

  defp remove_move_values(subquery_view, move_values) do
    Enum.reduce(move_values, subquery_view, fn {value, _original_value}, view ->
      MapSet.delete(view, value)
    end)
  end
end

defimpl Electric.Shapes.Consumer.Subqueries.StateMachine,
  for: Electric.Shapes.Consumer.Subqueries.Buffering do
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Subqueries
  alias Electric.Shapes.Consumer.Subqueries.Buffering
  alias Electric.Shapes.Consumer.Subqueries.MoveQueue

  def handle_event(state, %Transaction{} = txn) do
    next_state =
      state
      |> Buffering.maybe_buffer_boundary_from_txn(txn)
      |> Map.update!(:buffered_txns, &[txn | &1])

    if length(next_state.buffered_txns) > next_state.buffer_max_transactions do
      {[:shutdown], next_state}
    else
      Buffering.maybe_splice(next_state)
    end
  end

  def handle_event(state, {:global_last_seen_lsn, lsn}) do
    lsn = Subqueries.normalize_global_lsn(lsn)

    state
    |> Map.put(:latest_seen_lsn, lsn)
    |> Buffering.maybe_buffer_boundary_from_lsn(lsn)
    |> Buffering.maybe_splice()
  end

  def handle_event(state, {:materializer_changes, dep_handle, payload}) do
    :ok = Subqueries.validate_dependency_handle!(state, dep_handle)
    {dep_index, subquery_ref} = Map.fetch!(state.dependency_handle_to_ref, dep_handle)
    dep_view = Map.get(state.views_after_move, subquery_ref, MapSet.new())

    {[],
     Map.update!(
       state,
       :queue,
       &MoveQueue.enqueue(&1, dep_index, payload, dep_view)
     )}
  end

  def handle_event(%{snapshot: snapshot}, {:pg_snapshot_known, _new_snapshot})
      when not is_nil(snapshot) do
    raise ArgumentError, "received {:pg_snapshot_known, snapshot} more than once for one move-in"
  end

  def handle_event(state, {:pg_snapshot_known, snapshot}) do
    state
    |> Map.put(:snapshot, snapshot)
    |> Buffering.maybe_buffer_boundary_from_snapshot()
    |> Buffering.maybe_splice()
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
    |> Buffering.maybe_buffer_boundary_from_seen_lsn()
    |> Buffering.maybe_splice()
  end
end
