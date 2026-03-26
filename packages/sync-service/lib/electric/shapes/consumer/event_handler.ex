defmodule Electric.Shapes.Consumer.EventHandler do
  @moduledoc false

  alias Electric.Shapes.Consumer.Plan

  @type t() :: term()

  @callback handle_event(t(), term()) ::
              {:ok, t(), Plan.t()} | {:stop, term()}

  @spec handle_event(t(), term()) :: {:ok, t(), Plan.t()} | {:stop, term()}
  def handle_event(handler, event) do
    handler.__struct__.handle_event(handler, event)
  end
end
