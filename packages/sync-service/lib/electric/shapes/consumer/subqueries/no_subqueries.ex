defmodule Electric.Shapes.Consumer.Subqueries.NoSubqueries do
  @moduledoc false

  @enforce_keys [:shape, :stack_id, :shape_handle]
  defstruct [:shape, :stack_id, :shape_handle]

  @type t() :: %__MODULE__{
          shape: Electric.Shapes.Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t()
        }
end

defimpl Electric.Shapes.Consumer.Subqueries.StateMachine,
  for: Electric.Shapes.Consumer.Subqueries.NoSubqueries do
  alias Electric.Replication.Changes
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Materializer
  alias Electric.Shapes.Shape

  require Shape

  def handle_event(state, %Transaction{xid: xid, changes: changes}) do
    extra_refs =
      if Shape.are_deps_filled(state.shape) do
        refs = Materializer.get_all_as_refs(state.shape, state.stack_id)
        {refs, refs}
      end

    result =
      Enum.reduce_while(changes, [], fn change, acc ->
        case change do
          %Changes.TruncatedRelation{} ->
            {:halt, {:truncate, xid}}

          _ ->
            converted =
              Shape.convert_change(state.shape, change,
                stack_id: state.stack_id,
                shape_handle: state.shape_handle,
                extra_refs: extra_refs
              )

            {:cont, acc ++ converted}
        end
      end)

    case result do
      {:truncate, xid} ->
        {[{:truncate, xid}], state}

      [] ->
        {[], state}

      changes ->
        {[{:store, mark_last_change(changes)}], state}
    end
  end

  def handle_event(state, {:global_last_seen_lsn, _lsn}), do: {[], state}

  def handle_event(_state, {:pg_snapshot_known, _snapshot}) do
    raise ArgumentError, "received {:pg_snapshot_known, snapshot} in NoSubqueries state"
  end

  def handle_event(_state, {:query_move_in_complete, _rows, _move_in_lsn}) do
    raise ArgumentError, "received {:query_move_in_complete, ...} in NoSubqueries state"
  end

  def handle_event(_state, {:materializer_changes, _dep_handle, _payload}) do
    raise ArgumentError, "received {:materializer_changes, ...} in NoSubqueries state"
  end

  defp mark_last_change([]), do: []

  defp mark_last_change(changes) do
    {last, rest} = List.pop_at(changes, -1)
    rest ++ [%{last | last?: true}]
  end
end
