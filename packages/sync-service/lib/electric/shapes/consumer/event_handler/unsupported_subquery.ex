defmodule Electric.Shapes.Consumer.EventHandler.UnsupportedSubquery do
  @moduledoc false

  @behaviour Electric.Shapes.Consumer.EventHandler

  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Plan

  @enforce_keys [:shape, :stack_id, :shape_handle]
  defstruct [:shape, :stack_id, :shape_handle]

  @type t() :: %__MODULE__{
          shape: Electric.Shapes.Shape.t(),
          stack_id: String.t(),
          shape_handle: String.t()
        }

  @impl true
  def handle_event(state, %Transaction{} = txn) do
    # Unsupported subquery shapes can still process transactions via the
    # default path - they just can't handle dependency events.
    delegate = %Electric.Shapes.Consumer.EventHandler.Default{
      shape: state.shape,
      stack_id: state.stack_id,
      shape_handle: state.shape_handle
    }

    case Electric.Shapes.Consumer.EventHandler.Default.handle_event(delegate, txn) do
      {:ok, _default_handler, plan} -> {:ok, state, plan}
      {:stop, reason} -> {:stop, reason}
    end
  end

  def handle_event(_state, {:materializer_changes, _dep_handle, _payload}) do
    {:stop, :unsupported_subquery}
  end

  def handle_event(_state, {:pg_snapshot_known, _snapshot}) do
    {:stop, :unsupported_subquery}
  end

  def handle_event(_state, {:query_move_in_complete, _rows, _move_in_lsn}) do
    {:stop, :unsupported_subquery}
  end

  def handle_event(state, {:global_last_seen_lsn, _lsn}) do
    {:ok, state, %Plan{}}
  end

  @impl true
  def routing_views(_state), do: %{}
end
