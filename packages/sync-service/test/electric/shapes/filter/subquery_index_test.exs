defmodule Electric.Shapes.Filter.SubqueryIndexTest do
  use ExUnit.Case

  alias Electric.Shapes.Filter.SubqueryIndex
  alias Electric.Replication.Eval.Parser.{Func, Ref}

  setup do
    table = SubqueryIndex.new()
    %{table: table}
  end

  @root_table {"public", "child"}
  @subquery_ref ["$sublink", "0"]

  # A minimal DnfPlan with one positive subquery position
  defp make_plan(opts \\ []) do
    polarity = Keyword.get(opts, :polarity, :positive)
    dep_index = Keyword.get(opts, :dep_index, 0)
    subquery_ref = Keyword.get(opts, :subquery_ref, @subquery_ref)
    field = Keyword.get(opts, :field, "par_id")

    testexpr = %Ref{path: [field], type: :int8}
    ref = %Ref{path: subquery_ref, type: {:array, :int8}}

    ast = %Func{
      name: "sublink_membership_check",
      args: [testexpr, ref],
      type: :bool
    }

    %Electric.Shapes.DnfPlan{
      disjuncts: [],
      disjuncts_positions: [],
      position_count: 1,
      positions: %{
        0 => %{
          ast: ast,
          sql: "fake",
          is_subquery: true,
          negated: polarity == :negated,
          dependency_index: dep_index,
          subquery_ref: subquery_ref,
          tag_columns: [field]
        }
      },
      dependency_positions: %{dep_index => [0]},
      dependency_disjuncts: %{},
      dependency_polarities: %{dep_index => polarity},
      has_negated_subquery: polarity == :negated
    }
  end

  defp make_two_position_plan do
    testexpr_id = %Ref{path: ["id"], type: :int8}
    testexpr_par = %Ref{path: ["par_id"], type: :int8}
    sublink_ref = %Ref{path: @subquery_ref, type: {:array, :int8}}

    ast_id = %Func{
      name: "sublink_membership_check",
      args: [testexpr_id, sublink_ref],
      type: :bool
    }

    ast_par = %Func{
      name: "sublink_membership_check",
      args: [testexpr_par, sublink_ref],
      type: :bool
    }

    %Electric.Shapes.DnfPlan{
      disjuncts: [],
      disjuncts_positions: [],
      position_count: 2,
      positions: %{
        0 => %{
          ast: ast_id,
          sql: "fake",
          is_subquery: true,
          negated: false,
          dependency_index: 0,
          subquery_ref: @subquery_ref,
          tag_columns: ["id"]
        },
        1 => %{
          ast: ast_par,
          sql: "fake",
          is_subquery: true,
          negated: false,
          dependency_index: 0,
          subquery_ref: @subquery_ref,
          tag_columns: ["par_id"]
        }
      },
      dependency_positions: %{0 => [0, 1]},
      dependency_disjuncts: %{},
      dependency_polarities: %{0 => :positive},
      has_negated_subquery: false
    }
  end

  describe "register_shape/4 and positions_for_shape/2" do
    test "writes position metadata and fallback rows", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      # Shape positions recorded
      positions = SubqueryIndex.positions_for_shape(table, "s1")
      assert length(positions) == 1
      [{shape_handle, pos}] = positions
      assert shape_handle == "s1"
      assert pos == 0

      # Shape starts in fallback
      assert SubqueryIndex.fallback?(table, "s1", @root_table)

      # Position metadata written
      position_id = {"s1", 0}
      assert [{_, meta}] = :ets.lookup(table, {:position_meta, @root_table, position_id})
      assert meta.polarity == :positive
      assert meta.dependency_index == 0
      assert meta.subquery_ref == @subquery_ref
    end

    test "writes negated position metadata", %{table: table} do
      plan = make_plan(polarity: :negated)
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      position_id = {"s1", 0}
      [{_, meta}] = :ets.lookup(table, {:position_meta, @root_table, position_id})
      assert meta.polarity == :negated
    end
  end

  describe "seed_membership/6" do
    test "writes candidate rows for each matching position", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      view = MapSet.new([1, 2, 3])
      SubqueryIndex.seed_membership(table, "s1", @root_table, @subquery_ref, 0, view)

      position_id = {"s1", 0}

      # Candidate entries written
      for v <- [1, 2, 3] do
        assert :ets.member(table, {@root_table, position_id, v})
      end

      refute :ets.member(table, {@root_table, position_id, 4})
    end

    test "writes exact membership rows for each canonical subquery ref", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      view = MapSet.new([10, 20])
      SubqueryIndex.seed_membership(table, "s1", @root_table, @subquery_ref, 0, view)

      assert SubqueryIndex.member?(table, "s1", @subquery_ref, 10)
      assert SubqueryIndex.member?(table, "s1", @subquery_ref, 20)
      refute SubqueryIndex.member?(table, "s1", @subquery_ref, 30)
    end

    test "seeds multiple positions for the same dependency", %{table: table} do
      plan = make_two_position_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      view = MapSet.new([5])
      SubqueryIndex.seed_membership(table, "s1", @root_table, @subquery_ref, 0, view)

      # Both position_ids should have candidate entries
      assert :ets.member(table, {@root_table, {"s1", 0}, 5})
      assert :ets.member(table, {@root_table, {"s1", 1}, 5})
    end
  end

  describe "mark_ready/3" do
    test "clears fallback flag", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)
      assert SubqueryIndex.fallback?(table, "s1", @root_table)

      SubqueryIndex.mark_ready(table, "s1", @root_table)
      refute SubqueryIndex.fallback?(table, "s1", @root_table)
    end
  end

  describe "add_value/6 and remove_value/6" do
    test "add_value updates both routing and membership", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      SubqueryIndex.add_value(table, "s1", @root_table, @subquery_ref, 0, 42)

      # Candidate entry written
      position_id = {"s1", 0}
      assert :ets.member(table, {@root_table, position_id, 42})

      # Exact membership written
      assert SubqueryIndex.member?(table, "s1", @subquery_ref, 42)
    end

    test "remove_value removes both routing and membership", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      SubqueryIndex.add_value(table, "s1", @root_table, @subquery_ref, 0, 42)
      SubqueryIndex.remove_value(table, "s1", @root_table, @subquery_ref, 0, 42)

      position_id = {"s1", 0}
      refute :ets.member(table, {@root_table, position_id, 42})
      refute SubqueryIndex.member?(table, "s1", @subquery_ref, 42)
    end

    test "add_value updates all positions for the dependency", %{table: table} do
      plan = make_two_position_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      SubqueryIndex.add_value(table, "s1", @root_table, @subquery_ref, 0, 99)

      assert :ets.member(table, {@root_table, {"s1", 0}, 99})
      assert :ets.member(table, {@root_table, {"s1", 1}, 99})
    end
  end

  describe "unregister_shape/3" do
    test "removes candidate rows, membership, position metadata, and fallback", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      SubqueryIndex.seed_membership(
        table,
        "s1",
        @root_table,
        @subquery_ref,
        0,
        MapSet.new([1, 2])
      )

      # Verify data exists before unregister
      assert SubqueryIndex.has_positions?(table, "s1")
      assert SubqueryIndex.member?(table, "s1", @subquery_ref, 1)

      SubqueryIndex.unregister_shape(table, "s1", @root_table)

      # All rows for the shape should be gone
      refute SubqueryIndex.has_positions?(table, "s1")
      refute SubqueryIndex.member?(table, "s1", @subquery_ref, 1)
      refute SubqueryIndex.member?(table, "s1", @subquery_ref, 2)
      refute SubqueryIndex.fallback?(table, "s1", @root_table)
      assert SubqueryIndex.positions_for_shape(table, "s1") == []
    end

    test "does not remove rows belonging to other shapes", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)
      SubqueryIndex.register_shape(table, "s2", @root_table, plan)

      SubqueryIndex.seed_membership(table, "s1", @root_table, @subquery_ref, 0, MapSet.new([1]))
      SubqueryIndex.seed_membership(table, "s2", @root_table, @subquery_ref, 0, MapSet.new([1]))

      SubqueryIndex.unregister_shape(table, "s1", @root_table)

      # s2 still has its data
      assert SubqueryIndex.has_positions?(table, "s2")
      assert SubqueryIndex.member?(table, "s2", @subquery_ref, 1)
      assert SubqueryIndex.fallback?(table, "s2", @root_table)
    end
  end

  describe "candidates_for_record/3" do
    test "returns positive candidates matching the record", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)
      SubqueryIndex.seed_membership(table, "s1", @root_table, @subquery_ref, 0, MapSet.new([5]))
      SubqueryIndex.mark_ready(table, "s1", @root_table)

      assert MapSet.member?(
               SubqueryIndex.candidates_for_record(table, @root_table, %{"par_id" => "5"}),
               "s1"
             )

      refute MapSet.member?(
               SubqueryIndex.candidates_for_record(table, @root_table, %{"par_id" => "99"}),
               "s1"
             )
    end

    test "returns negated candidates when value is NOT in membership", %{table: table} do
      plan = make_plan(polarity: :negated)
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)
      SubqueryIndex.seed_membership(table, "s1", @root_table, @subquery_ref, 0, MapSet.new([5]))
      SubqueryIndex.mark_ready(table, "s1", @root_table)

      # Value 5 IS in membership, so negated position does NOT match
      refute MapSet.member?(
               SubqueryIndex.candidates_for_record(table, @root_table, %{"par_id" => "5"}),
               "s1"
             )

      # Value 99 is NOT in membership, so negated position DOES match
      assert MapSet.member?(
               SubqueryIndex.candidates_for_record(table, @root_table, %{"par_id" => "99"}),
               "s1"
             )
    end

    test "includes fallback shapes regardless of record values", %{table: table} do
      plan = make_plan()
      SubqueryIndex.register_shape(table, "s1", @root_table, plan)

      # Not marked ready, so s1 is in fallback
      candidates = SubqueryIndex.candidates_for_record(table, @root_table, %{"par_id" => "99"})
      assert MapSet.member?(candidates, "s1")
    end
  end

  describe "register_fallback_shape/3" do
    test "registers shape on fallback with no indexed positions", %{table: table} do
      SubqueryIndex.register_fallback_shape(table, "s1", @root_table)

      assert SubqueryIndex.fallback?(table, "s1", @root_table)
      assert SubqueryIndex.positions_for_shape(table, "s1") == []

      candidates = SubqueryIndex.candidates_for_record(table, @root_table, %{"par_id" => "1"})
      assert MapSet.member?(candidates, "s1")
    end
  end

  describe "for_stack/1" do
    test "stores and retrieves table ref by stack_id" do
      table = SubqueryIndex.new(stack_id: "test-stack-123")
      assert SubqueryIndex.for_stack("test-stack-123") == table
    end

    test "returns nil for unknown stack" do
      assert SubqueryIndex.for_stack("nonexistent-stack") == nil
    end
  end
end
