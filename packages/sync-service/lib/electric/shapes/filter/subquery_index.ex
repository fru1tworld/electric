defmodule Electric.Shapes.Filter.SubqueryIndex do
  @moduledoc """
  ETS-backed reverse index for subquery membership in the Filter.

  Stores per-position static metadata and dynamic membership entries
  that consumers update as their dependency views change.

  ## ETS key patterns

  - Candidate lookup: `{{root_table, position_id, typed_value}, true}`
  - Exact membership (for callback-based evaluation):
    `{{:membership, shape_handle, subquery_ref, typed_value}, true}`
  - Per-position metadata:
    `{{:position_meta, root_table, position_id}, %{...}}`
  - Per-table registered positions:
    `{{:table_position, root_table}, position_id}`
  - Per-shape positions:
    `{{:shape_positions, shape_handle}, [position_id, ...]}`
  - Fallback shapes (not yet seeded or not indexable):
    `{{:fallback, root_table, shape_handle}, true}`
  """

  alias Electric.Replication.Eval.Expr
  alias Electric.Replication.Eval.Runner
  alias Electric.Shapes.DnfPlan

  @type t :: :ets.tid()
  @type position_id :: {term(), non_neg_integer()}

  @doc """
  Create a new SubqueryIndex ETS table.

  The table is `:public` so that consumer processes can seed and update
  membership entries from their own process, while the ShapeLogCollector
  (which owns the Filter) reads candidates during event routing.

  If `stack_id` is provided, the table ref is stored in persistent_term
  so consumers can look it up via `for_stack/1`.
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    table = :ets.new(:subquery_index, [:bag, :public])

    if stack_id = Keyword.get(opts, :stack_id) do
      :persistent_term.put({__MODULE__, stack_id}, table)
    end

    table
  end

  @doc """
  Look up the SubqueryIndex table for a stack.

  Returns the table ref or `nil` if not yet initialized.
  """
  @spec for_stack(String.t()) :: t() | nil
  def for_stack(stack_id) do
    :persistent_term.get({__MODULE__, stack_id}, nil)
  end

  @doc """
  Register a shape's subquery positions from a compiled DnfPlan.

  Each position id is scoped to the shape so shapes on the same root table do
  not collide just because their DNF plans both have a position `0`.
  """
  @spec register_shape(t(), term(), term(), DnfPlan.t()) :: :ok
  def register_shape(table, shape_handle, root_table, %DnfPlan{} = plan) do
    positions =
      plan.positions
      |> Enum.filter(fn {_pos, info} -> info.is_subquery end)
      |> Enum.map(fn {pos, info} ->
        position_id = {shape_handle, pos}

        :ets.insert(table, {
          {:position_meta, root_table, position_id},
          %{
            ast: info.ast,
            dependency_index: info.dependency_index,
            subquery_ref: info.subquery_ref,
            polarity: if(info.negated, do: :negated, else: :positive)
          }
        })

        :ets.insert(table, {{:table_position, root_table}, position_id})
        position_id
      end)

    :ets.insert(table, {{:shape_positions, shape_handle}, positions})
    :ets.insert(table, {{:fallback, root_table, shape_handle}, true})

    :ok
  end

  @doc """
  Register a shape on the conservative fallback path without any indexed
  positions. Used for shapes whose subquery positions are not indexable.
  """
  @spec register_fallback_shape(t(), term(), term()) :: :ok
  def register_fallback_shape(table, shape_handle, root_table) do
    :ets.insert_new(table, {{:shape_positions, shape_handle}, []})
    :ets.insert(table, {{:fallback, root_table, shape_handle}, true})
    :ok
  end

  @doc """
  Unregister a shape from the index.

  Removes all reverse-index rows, exact membership entries, static position
  metadata, and fallback/buffering flags for the shape.
  """
  @spec unregister_shape(t(), term(), term()) :: :ok
  def unregister_shape(table, shape_handle, root_table) do
    for position_id <- positions_for_shape(table, shape_handle) do
      :ets.match_delete(table, {{root_table, position_id, :_}, :_})
      :ets.delete(table, {:position_meta, root_table, position_id})
      :ets.match_delete(table, {{:table_position, root_table}, position_id})
    end

    :ets.match_delete(table, {{:membership, shape_handle, :_, :_}, true})
    :ets.delete(table, {:shape_positions, shape_handle})
    :ets.delete(table, {:fallback, root_table, shape_handle})

    :ok
  end

  @doc """
  Seed membership entries from a dependency view.

  Called by the consumer when it has loaded its initial views.
  Adds candidate lookup entries and exact membership entries.
  """
  @spec seed_membership(t(), term(), term(), [String.t()], non_neg_integer(), MapSet.t()) :: :ok
  def seed_membership(table, shape_handle, root_table, subquery_ref, dep_index, view) do
    positions = positions_for_shape_dependency(table, shape_handle, root_table, dep_index)

    for position_id <- positions, value <- view do
      add_candidate_value(table, root_table, position_id, value)
    end

    for value <- view do
      add_exact_member(table, shape_handle, subquery_ref, value)
    end

    :ok
  end

  @doc """
  Mark a shape as ready for indexed routing.
  """
  @spec mark_ready(t(), term(), term()) :: :ok
  def mark_ready(table, shape_handle, root_table) do
    :ets.delete(table, {:fallback, root_table, shape_handle})
    :ok
  end

  @doc """
  Add a value to both the routing index and the exact membership set for a
  specific shape dependency.
  """
  @spec add_value(t(), term(), term(), [String.t()], non_neg_integer(), term()) :: :ok
  def add_value(table, shape_handle, root_table, subquery_ref, dep_index, value) do
    positions = positions_for_shape_dependency(table, shape_handle, root_table, dep_index)

    for position_id <- positions do
      add_candidate_value(table, root_table, position_id, value)
    end

    add_exact_member(table, shape_handle, subquery_ref, value)
    :ok
  end

  @doc """
  Remove a value from both the routing index and the exact membership set for a
  specific shape dependency.
  """
  @spec remove_value(t(), term(), term(), [String.t()], non_neg_integer(), term()) :: :ok
  def remove_value(table, shape_handle, root_table, subquery_ref, dep_index, value) do
    positions = positions_for_shape_dependency(table, shape_handle, root_table, dep_index)

    for position_id <- positions do
      remove_candidate_value(table, root_table, position_id, value)
    end

    remove_exact_member(table, shape_handle, subquery_ref, value)
    :ok
  end

  @doc """
  Add a value to one concrete routing position.
  """
  @spec add_candidate_value(t(), term(), position_id(), term()) :: :ok
  def add_candidate_value(table, root_table, position_id, value) do
    :ets.insert(table, {{root_table, position_id, value}, true})
    :ok
  end

  @doc """
  Remove a value from one concrete routing position.
  """
  @spec remove_candidate_value(t(), term(), position_id(), term()) :: :ok
  def remove_candidate_value(table, root_table, position_id, value) do
    :ets.delete(table, {root_table, position_id, value})
    :ok
  end

  @doc """
  Add one exact membership value for callback-based verification.
  """
  @spec add_exact_member(t(), term(), [String.t()], term()) :: :ok
  def add_exact_member(table, shape_handle, subquery_ref, value) do
    :ets.insert(table, {{:membership, shape_handle, subquery_ref, value}, true})
    :ok
  end

  @doc """
  Remove one exact membership value for callback-based verification.
  """
  @spec remove_exact_member(t(), term(), [String.t()], term()) :: :ok
  def remove_exact_member(table, shape_handle, subquery_ref, value) do
    :ets.delete(table, {:membership, shape_handle, subquery_ref, value})
    :ok
  end

  @doc """
  Get candidate shape handles for a record change on a root table.

  Evaluates the left-hand comparison expression for each registered
  subquery position against the record, looks up matching candidates,
  and derives the candidate set for both positive and negated positions.
  """
  @spec candidates_for_record(t(), term(), map()) :: MapSet.t()
  def candidates_for_record(table, root_table, record) do
    indexed_candidates =
      Enum.reduce(registered_positions(table, root_table), MapSet.new(), fn {position_id, meta},
                                                                            acc ->
        candidates =
          case evaluate_position_lhs(meta, record) do
            {:ok, typed_value} ->
              candidates_for_position(table, root_table, position_id, typed_value, meta)

            :error ->
              MapSet.new([shape_handle_from_position(position_id)])
          end

        MapSet.union(acc, candidates)
      end)

    MapSet.union(indexed_candidates, fallback_shapes(table, root_table))
  end

  @doc """
  Check if a specific shape has a value in its current dependency view
  for a canonical subquery ref.
  """
  @spec member?(t(), term(), [String.t()], term()) :: boolean()
  def member?(table, shape_handle, subquery_ref, typed_value) do
    :ets.member(table, {:membership, shape_handle, subquery_ref, typed_value})
  end

  @doc """
  Returns all shape handles that are in the fallback set for a table.
  """
  @spec fallback_shapes(t(), term()) :: MapSet.t()
  def fallback_shapes(table, root_table) do
    table
    |> :ets.match({{:fallback, root_table, :"$1"}, :_})
    |> List.flatten()
    |> MapSet.new()
  end

  @doc """
  Check if a shape is in the fallback set.
  """
  @spec fallback?(t(), term(), term()) :: boolean()
  def fallback?(table, shape_handle, root_table) do
    :ets.member(table, {:fallback, root_table, shape_handle})
  end

  @doc """
  Check if a shape has any registered positions.
  """
  @spec has_positions?(t(), term()) :: boolean()
  def has_positions?(table, shape_handle) do
    :ets.member(table, {:shape_positions, shape_handle})
  end

  @doc """
  Return the registered positions for a shape.
  """
  @spec positions_for_shape(t(), term()) :: [position_id()]
  def positions_for_shape(table, shape_handle) do
    case :ets.lookup(table, {:shape_positions, shape_handle}) do
      [{_, positions}] -> positions
      [] -> []
    end
  end

  # -- Private helpers --

  defp registered_positions(table, root_table) do
    table
    |> :ets.match({{:table_position, root_table}, :"$1"})
    |> List.flatten()
    |> Enum.uniq()
    |> Enum.flat_map(fn position_id ->
      case :ets.lookup(table, {:position_meta, root_table, position_id}) do
        [{_, meta}] -> [{position_id, meta}]
        [] -> []
      end
    end)
  end

  defp positions_for_shape_dependency(table, shape_handle, root_table, dep_index) do
    table
    |> positions_for_shape(shape_handle)
    |> Enum.filter(fn position_id ->
      case :ets.lookup(table, {:position_meta, root_table, position_id}) do
        [{_, %{dependency_index: ^dep_index}}] -> true
        _ -> false
      end
    end)
  end

  defp candidates_for_position(table, root_table, position_id, typed_value, meta) do
    shape_handle = shape_handle_from_position(position_id)
    matched? = :ets.member(table, {root_table, position_id, typed_value})

    case {meta.polarity, matched?} do
      {:positive, true} -> MapSet.new([shape_handle])
      {:negated, false} -> MapSet.new([shape_handle])
      _ -> MapSet.new()
    end
  end

  defp shape_handle_from_position({shape_handle, _pos}), do: shape_handle

  defp evaluate_position_lhs(meta, record) do
    testexpr = extract_testexpr(meta.ast)
    expr = Expr.wrap_parser_part(testexpr)

    case Runner.record_to_ref_values(expr.used_refs, record) do
      {:ok, ref_values} ->
        case Runner.execute(expr, ref_values) do
          {:ok, value} -> {:ok, value}
          _ -> :error
        end

      _ ->
        :error
    end
  end

  defp extract_testexpr(%{name: "sublink_membership_check", args: [testexpr, _]}), do: testexpr
end
