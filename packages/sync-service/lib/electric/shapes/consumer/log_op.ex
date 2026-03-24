defmodule Electric.Shapes.Consumer.LogOp do
  @moduledoc false

  defmodule AppendChanges do
    @moduledoc false
    defstruct changes: [], default_xid: nil
  end

  defmodule AppendControl do
    @moduledoc false
    defstruct message: nil
  end

  defmodule AppendMoveInSnapshot do
    @moduledoc false
    defstruct rows: []
  end
end
