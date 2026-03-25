defmodule Electric.Utils.ResultStream do
  @moduledoc """
  Composable operations on streams of `{:ok, value} | {:error, reason}` tuples.

  Short-circuits on the first error encountered, avoiding unnecessary work.
  """

  @type result(ok, err) :: {:ok, ok} | {:error, err}

  @doc """
  Lazily flat-maps over a stream of result tuples.

  For `{:ok, value}` items, applies `fun` to the unwrapped value. `fun` must
  return a list of unwrapped values which are emitted individually.

  `{:error, reason}` items pass through unchanged and halt further processing.
  """
  @spec flat_map(Enumerable.t(), (term() -> [term()])) :: Enumerable.t()
  def flat_map(enumerable, fun) when is_function(fun, 1) do
    Stream.transform(enumerable, :cont, fn
      _item, :halt ->
        {:halt, :halt}

      {:ok, value}, :cont ->
        results = fun.(value)
        {Enum.map(results, &{:ok, &1}), :cont}

      {:error, _reason} = error, :cont ->
        {[error], :halt}
    end)
  end

  @doc """
  Consumes a stream of result tuples into a single result.

  Returns `{:ok, list}` if all items are `{:ok, value}`, collecting the
  unwrapped values. Returns `{:error, reason}` on the first error encountered.
  """
  @spec to_list(Enumerable.t()) :: {:ok, [term()]} | {:error, term()}
  def to_list(enumerable) do
    enumerable
    |> Enum.reduce_while([], fn
      {:ok, value}, acc -> {:cont, [value | acc]}
      {:error, reason}, _acc -> {:halt, {:error, reason}}
    end)
    |> case do
      {:error, _reason} = error -> error
      acc -> {:ok, Enum.reverse(acc)}
    end
  end
end
