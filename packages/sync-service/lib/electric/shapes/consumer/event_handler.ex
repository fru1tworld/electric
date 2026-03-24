defmodule Electric.Shapes.Consumer.EventHandler do
  @moduledoc false

  alias Electric.Shapes.Consumer.Plan

  @type t() :: term()

  @callback handle_event(t(), term()) ::
              {:ok, t(), Plan.t()} | {:stop, term()}

  @callback routing_views(t()) :: %{[String.t()] => MapSet.t()}

  @spec handle_event(t(), term()) :: {:ok, t(), Plan.t()} | {:stop, term()}
  def handle_event(handler, event) do
    handler.__struct__.handle_event(handler, event)
  end

  @spec routing_views(t()) :: %{[String.t()] => MapSet.t()}
  def routing_views(handler) do
    handler.__struct__.routing_views(handler)
  end
end
