defmodule Electric.Shapes.Filter.Indexes.SubqueryIndex do
  @moduledoc """
  Routes shapes whose current WhereCondition node is a pure subquery predicate.

  Storage is kept in `subquery_cond_table` as:

  - `{{condition_id, shape_id}, next_condition_id}`
  - `{:count, condition_id} -> non_neg_integer()`

  The actual subquery membership and candidate lookup live in
  `Electric.Shapes.Filter.SubqueryIndex`; this module just ties those candidates
  into the `WhereCondition` tree.
  """

  alias Electric.Shapes.Filter
  alias Electric.Shapes.Filter.SubqueryIndex, as: ReverseIndex
  alias Electric.Shapes.Filter.WhereCondition

  @spec add_shape(Filter.t(), reference(), term(), map()) :: :ok
  def add_shape(
        %Filter{subquery_cond_table: table} = filter,
        condition_id,
        shape_id,
        optimisation
      ) do
    next_condition_id = make_ref()
    WhereCondition.init(filter, next_condition_id)
    WhereCondition.add_shape(filter, next_condition_id, shape_id, optimisation.and_where)

    :ets.insert(table, {{condition_id, shape_id}, next_condition_id})
    increment_count(table, condition_id)
    :ok
  end

  @spec remove_shape(Filter.t(), reference(), term(), map()) :: :deleted | :ok
  def remove_shape(
        %Filter{subquery_cond_table: table} = filter,
        condition_id,
        shape_id,
        optimisation
      ) do
    case :ets.lookup(table, {condition_id, shape_id}) do
      [] ->
        :deleted

      [{_, next_condition_id}] ->
        _ =
          WhereCondition.remove_shape(filter, next_condition_id, shape_id, optimisation.and_where)

        :ets.delete(table, {condition_id, shape_id})

        if decrement_count(table, condition_id) == 0 do
          :deleted
        else
          :ok
        end
    end
  end

  @spec affected_shapes(Filter.t(), reference(), term(), String.t(), map()) :: MapSet.t()
  def affected_shapes(
        %Filter{subquery_cond_table: table, subquery_index: reverse_index} = filter,
        condition_id,
        _field,
        table_name,
        record
      ) do
    candidates = ReverseIndex.candidates_for_record(reverse_index, table_name, record)

    table
    |> :ets.match({{condition_id, :"$1"}, :"$2"})
    |> Enum.reduce(MapSet.new(), fn [shape_id, next_condition_id], acc ->
      if MapSet.member?(candidates, shape_id) do
        MapSet.union(
          acc,
          WhereCondition.affected_shapes(filter, next_condition_id, table_name, record, false)
        )
      else
        acc
      end
    end)
  end

  @spec all_shape_ids(Filter.t(), reference(), term()) :: MapSet.t()
  def all_shape_ids(%Filter{subquery_cond_table: table} = filter, condition_id, _field) do
    table
    |> :ets.match({{condition_id, :"$1"}, :"$2"})
    |> Enum.reduce(MapSet.new(), fn [_shape_id, next_condition_id], acc ->
      MapSet.union(acc, WhereCondition.all_shape_ids(filter, next_condition_id))
    end)
  end

  defp increment_count(table, condition_id) do
    count_key = {:count, condition_id}

    case :ets.lookup(table, count_key) do
      [] -> :ets.insert(table, {count_key, 1})
      [{_, count}] -> :ets.insert(table, {count_key, count + 1})
    end
  end

  defp decrement_count(table, condition_id) do
    count_key = {:count, condition_id}
    [{_, count}] = :ets.lookup(table, count_key)
    new_count = count - 1

    if new_count == 0 do
      :ets.delete(table, count_key)
    else
      :ets.insert(table, {count_key, new_count})
    end

    new_count
  end
end
