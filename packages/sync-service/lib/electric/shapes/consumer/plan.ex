defmodule Electric.Shapes.Consumer.Plan do
  @moduledoc false

  defstruct log_ops: [], effects: [], ack_source_offset: nil

  @type t() :: %__MODULE__{
          log_ops: [log_op()],
          effects: [effect()],
          ack_source_offset: Electric.Replication.LogOffset.t() | nil
        }

  @type log_op() ::
          %Electric.Shapes.Consumer.LogOp.AppendChanges{}
          | %Electric.Shapes.Consumer.LogOp.AppendControl{}
          | %Electric.Shapes.Consumer.LogOp.AppendMoveInSnapshot{}

  @type effect() ::
          %Electric.Shapes.Consumer.Effect.StartMoveInQuery{}
          | %Electric.Shapes.Consumer.Effect.SubscribeGlobalLsn{}
          | %Electric.Shapes.Consumer.Effect.UnsubscribeGlobalLsn{}
          | %Electric.Shapes.Consumer.Effect.AddToSubqueryIndex{}
          | %Electric.Shapes.Consumer.Effect.RemoveFromSubqueryIndex{}
end
