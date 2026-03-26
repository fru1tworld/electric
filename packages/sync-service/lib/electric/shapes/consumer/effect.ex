defmodule Electric.Shapes.Consumer.Effect do
  @moduledoc false

  defmodule StartMoveInQuery do
    @moduledoc false
    defstruct []
  end

  defmodule SubscribeGlobalLsn do
    @moduledoc false
    defstruct []
  end

  defmodule UnsubscribeGlobalLsn do
    @moduledoc false
    defstruct []
  end

  defmodule AddToSubqueryIndex do
    @moduledoc false
    defstruct [:dep_index, :subquery_ref, :values]
  end

  defmodule RemoveFromSubqueryIndex do
    @moduledoc false
    defstruct [:dep_index, :subquery_ref, :values]
  end
end
