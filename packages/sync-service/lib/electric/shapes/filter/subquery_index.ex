defmodule Electric.Shapes.Filter.SubqueryIndex do
  @moduledoc """
  ETS-backed reverse index for subquery membership in the Filter.

  Stores per-position static metadata and dynamic membership entries
  that consumers update as their dependency views change.

  ## ETS key patterns

  - Candidate lookup: `{{root_table, position_id, typed_value}, shape_handle}`
  - Exact membership (for callback-based evaluation):
    `{{shape_handle, subquery_ref, typed_value}, true}`
  - Per-position metadata:
    `{{:position_meta, root_table, position_id}, %{...}}`
  - Per-position registered handles:
    `{{root_table, position_id, :positive}, shape_handle}`
    `{{root_table, position_id, :negated}, shape_handle}`
  - Per-shape positions (for teardown):
    `{{:shape_positions, shape_handle}, [{root_table, position_id}, ...]}`
  - Fallback shapes (not yet seeded by consumer):
    `{{:fallback, root_table, shape_handle}, true}`
  """

  alias Electric.Replication.Eval.Expr
  alias Electric.Replication.Eval.Runner
  alias Electric.Shapes.DnfPlan

  @type t :: :ets.tid()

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

  Extracts every subquery position that can be evaluated from the
  root-table record and registers its static metadata and shape-handle
  polarity in the index.
  """
  @spec register_shape(t(), term(), term(), DnfPlan.t()) :: :ok
  def register_shape(table, shape_handle, root_table, %DnfPlan{} = plan) do
    positions =
      plan.positions
      |> Enum.filter(fn {_pos, info} -> info.is_subquery end)
      |> Enum.map(fn {pos, info} ->
        # Register position metadata (idempotent - :bag will add duplicates, but
        # we look up by match so this is fine; we deduplicate on read)
        :ets.insert(table, {
          {:position_meta, root_table, pos},
          %{
            ast: info.ast,
            dependency_index: info.dependency_index,
            subquery_ref: info.subquery_ref,
            polarity: if(info.negated, do: :negated, else: :positive)
          }
        })

        # Register shape handle under the appropriate polarity
        polarity = if info.negated, do: :negated, else: :positive
        :ets.insert(table, {{root_table, pos, polarity}, shape_handle})

        {root_table, pos}
      end)

    # Store shape positions for teardown
    :ets.insert(table, {{:shape_positions, shape_handle}, positions})

    # Register as fallback until consumer seeds membership
    :ets.insert(table, {{:fallback, root_table, shape_handle}, true})

    :ok
  end

  @doc """
  Unregister a shape from the index.

  Removes all reverse-index rows, polarity registrations,
  position metadata (if no other shapes use it), and fallback entries.
  """
  @spec unregister_shape(t(), term(), term()) :: :ok
  def unregister_shape(table, shape_handle, root_table) do
    # Get shape positions
    positions =
      case :ets.lookup(table, {:shape_positions, shape_handle}) do
        [{_, pos_list}] -> pos_list
        [] -> []
      end

    # Remove polarity registrations and candidate lookup entries
    for {rt, pos} <- positions do
      :ets.match_delete(table, {{rt, pos, :positive}, shape_handle})
      :ets.match_delete(table, {{rt, pos, :negated}, shape_handle})
      # Remove candidate lookup entries for this shape
      :ets.match_delete(table, {{rt, pos, :_}, shape_handle})
    end

    # Remove exact membership entries
    :ets.match_delete(table, {{shape_handle, :_, :_}, true})

    # Remove shape positions
    :ets.delete(table, {:shape_positions, shape_handle})

    # Remove fallback entry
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
    # Find all positions for this dependency index on this root table
    positions = positions_for_dependency(table, root_table, dep_index)

    # Add candidate lookup entries for each position
    for {_rt, pos} <- positions, value <- view do
      :ets.insert(table, {{root_table, pos, value}, shape_handle})
    end

    # Add exact membership entries keyed by canonical subquery_ref
    for value <- view do
      :ets.insert(table, {{shape_handle, subquery_ref, value}, true})
    end

    :ok
  end

  @doc """
  Mark a shape as ready (remove from fallback set).

  Called after the consumer has seeded all its dependency views.
  """
  @spec mark_ready(t(), term(), term()) :: :ok
  def mark_ready(table, shape_handle, root_table) do
    :ets.delete(table, {:fallback, root_table, shape_handle})
    :ok
  end

  @doc """
  Add a value to the reverse index for a specific shape and dependency.
  """
  @spec add_value(t(), term(), term(), [String.t()], non_neg_integer(), term()) :: :ok
  def add_value(table, shape_handle, root_table, subquery_ref, dep_index, value) do
    positions = positions_for_dependency(table, root_table, dep_index)

    for {_rt, pos} <- positions do
      :ets.insert(table, {{root_table, pos, value}, shape_handle})
    end

    :ets.insert(table, {{shape_handle, subquery_ref, value}, true})
    :ok
  end

  @doc """
  Remove a value from the reverse index for a specific shape and dependency.
  """
  @spec remove_value(t(), term(), term(), [String.t()], non_neg_integer(), term()) :: :ok
  def remove_value(table, shape_handle, root_table, subquery_ref, dep_index, value) do
    positions = positions_for_dependency(table, root_table, dep_index)

    for {_rt, pos} <- positions do
      :ets.match_delete(table, {{root_table, pos, value}, shape_handle})
    end

    :ets.match_delete(table, {{shape_handle, subquery_ref, value}, true})
    :ok
  end

  @doc """
  Get candidate shape handles for a record change on a root table.

  Evaluates the left-hand comparison expression for each registered
  subquery position against the record, looks up matching handles,
  and derives candidates for both positive and negated positions.

  Returns the union of all candidate handles plus any fallback shapes.
  """
  @spec candidates_for_record(t(), term(), map()) :: MapSet.t()
  def candidates_for_record(table, root_table, record) do
    positions = registered_positions(table, root_table)

    indexed_candidates =
      Enum.reduce(positions, MapSet.new(), fn {pos, meta}, acc ->
        case evaluate_position_lhs(meta, record) do
          {:ok, typed_value} ->
            positive = positive_candidates(table, root_table, pos, typed_value)
            negated = negated_candidates(table, root_table, pos, typed_value)
            acc |> MapSet.union(positive) |> MapSet.union(negated)

          :error ->
            # Can't evaluate - include all shapes for this position as candidates
            all_position_shapes(table, root_table, pos)
            |> MapSet.union(acc)
        end
      end)

    MapSet.union(indexed_candidates, fallback_shapes(table, root_table))
  end

  @doc """
  Check if a specific shape has a value in its current dependency view
  for a canonical subquery ref.

  Used for callback-based exact verification in WhereClause evaluation.
  """
  @spec member?(t(), term(), [String.t()], term()) :: boolean()
  def member?(table, shape_handle, subquery_ref, typed_value) do
    :ets.member(table, {shape_handle, subquery_ref, typed_value})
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

  # -- Private helpers --

  defp registered_positions(table, root_table) do
    table
    |> :ets.match({{:position_meta, root_table, :"$1"}, :"$2"})
    |> Enum.map(fn [pos, meta] -> {pos, meta} end)
    |> Enum.uniq_by(fn {pos, _} -> pos end)
  end

  defp positions_for_dependency(table, root_table, dep_index) do
    table
    |> :ets.match({{:position_meta, root_table, :"$1"}, :"$2"})
    |> Enum.filter(fn [_pos, meta] -> meta.dependency_index == dep_index end)
    |> Enum.map(fn [pos, _meta] -> {root_table, pos} end)
    |> Enum.uniq()
  end

  defp evaluate_position_lhs(meta, record) do
    # Extract the test expression from the sublink_membership_check AST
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

  defp positive_candidates(table, root_table, pos, typed_value) do
    # Lookup shapes that have this value in their positive membership
    matching =
      table
      |> :ets.lookup({root_table, pos, typed_value})
      |> Enum.map(fn {_, shape_handle} -> shape_handle end)
      |> MapSet.new()

    # Only include shapes that are registered as positive for this position
    positive_shapes =
      table
      |> :ets.lookup({root_table, pos, :positive})
      |> Enum.map(fn {_, shape_handle} -> shape_handle end)
      |> MapSet.new()

    MapSet.intersection(matching, positive_shapes)
  end

  defp negated_candidates(table, root_table, pos, typed_value) do
    # All shapes registered as negated for this position
    all_negated =
      table
      |> :ets.lookup({root_table, pos, :negated})
      |> Enum.map(fn {_, shape_handle} -> shape_handle end)
      |> MapSet.new()

    if MapSet.size(all_negated) == 0 do
      MapSet.new()
    else
      # Shapes that have this value in their membership (which means the
      # negated predicate is FALSE for them - the value IS in the subquery)
      matching =
        table
        |> :ets.lookup({root_table, pos, typed_value})
        |> Enum.map(fn {_, shape_handle} -> shape_handle end)
        |> MapSet.new()

      # Negated candidates = all negated shapes MINUS those that match
      MapSet.difference(all_negated, matching)
    end
  end

  defp all_position_shapes(table, root_table, pos) do
    positive =
      table
      |> :ets.lookup({root_table, pos, :positive})
      |> Enum.map(fn {_, shape_handle} -> shape_handle end)
      |> MapSet.new()

    negated =
      table
      |> :ets.lookup({root_table, pos, :negated})
      |> Enum.map(fn {_, shape_handle} -> shape_handle end)
      |> MapSet.new()

    MapSet.union(positive, negated)
  end
end
