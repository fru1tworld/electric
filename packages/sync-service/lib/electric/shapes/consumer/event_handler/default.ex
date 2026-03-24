defmodule Electric.Shapes.Consumer.EventHandler.Default do
  @moduledoc false

  @behaviour Electric.Shapes.Consumer.EventHandler

  alias Electric.Replication.Changes
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.LogOp
  alias Electric.Shapes.Consumer.Materializer
  alias Electric.Shapes.Consumer.Plan
  alias Electric.Shapes.Shape

  require Shape

  @enforce_keys [:shape, :stack_id, :shape_handle]
  defstruct [:shape, :stack_id, :shape_handle]

  @type t() :: %__MODULE__{
          shape: Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t()
        }

  @impl true
  def handle_event(state, %Transaction{
        xid: xid,
        last_log_offset: last_log_offset,
        changes: changes
      }) do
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
      {:truncate, _xid} ->
        {:stop, {:truncate, xid}}

      [] ->
        {:ok, state, %Plan{ack_source_offset: last_log_offset}}

      changes ->
        plan = %Plan{
          log_ops: [%LogOp.AppendChanges{changes: mark_last_change(changes), default_xid: xid}],
          ack_source_offset: last_log_offset
        }

        {:ok, state, plan}
    end
  end

  def handle_event(state, {:global_last_seen_lsn, _lsn}) do
    {:ok, state, %Plan{}}
  end

  def handle_event(_state, {:pg_snapshot_known, _snapshot}) do
    raise ArgumentError, "received {:pg_snapshot_known, snapshot} in Default handler"
  end

  def handle_event(_state, {:query_move_in_complete, _rows, _move_in_lsn}) do
    raise ArgumentError, "received {:query_move_in_complete, ...} in Default handler"
  end

  def handle_event(_state, {:materializer_changes, _dep_handle, _payload}) do
    raise ArgumentError, "received {:materializer_changes, ...} in Default handler"
  end

  @impl true
  def routing_views(_state), do: %{}

  defp mark_last_change([]), do: []

  defp mark_last_change(changes) do
    {last, rest} = List.pop_at(changes, -1)
    rest ++ [%{last | last?: true}]
  end
end
