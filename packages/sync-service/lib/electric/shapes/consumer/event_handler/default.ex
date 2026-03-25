defmodule Electric.Shapes.Consumer.EventHandler.Default do
  @moduledoc false

  @behaviour Electric.Shapes.Consumer.EventHandler

  alias Electric.Replication.Changes
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.LogOp
  alias Electric.Shapes.Consumer.Plan
  alias Electric.Shapes.Shape
  alias Electric.Utils.ResultStream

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
    changes
    |> Stream.map(&error_on_truncate/1)
    |> ResultStream.flat_map(
      &Shape.convert_change(state.shape, &1,
        stack_id: state.stack_id,
        shape_handle: state.shape_handle
      )
    )
    |> ResultStream.to_list()
    |> case do
      {:error, :truncate} ->
        {:stop, {:truncate, xid}}

      {:ok, []} ->
        {:ok, state, %Plan{ack_source_offset: last_log_offset}}

      {:ok, changes} ->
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

  @impl true
  def routing_views(_state), do: %{}

  defp mark_last_change([]), do: []

  defp mark_last_change(changes) do
    [last | rest] = Enum.reverse(changes)
    Enum.reverse([%{last | last?: true} | rest])
  end

  defp error_on_truncate(%Changes.TruncatedRelation{}), do: {:error, :truncate}
  defp error_on_truncate(change), do: {:ok, change}
end
