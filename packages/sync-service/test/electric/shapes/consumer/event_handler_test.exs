defmodule Electric.Shapes.Consumer.EventHandlerTest do
  use ExUnit.Case, async: true

  alias Electric.Postgres.Lsn
  alias Electric.Replication.Changes
  alias Electric.Replication.Changes.Transaction
  alias Electric.Shapes.Consumer.Effect
  alias Electric.Shapes.Consumer.EventHandler
  alias Electric.Shapes.Consumer.EventHandler.Subqueries.Buffering
  alias Electric.Shapes.Consumer.EventHandler.Subqueries.Steady
  alias Electric.Shapes.Consumer.LogOp
  alias Electric.Shapes.Consumer.Plan
  alias Electric.Shapes.DnfPlan
  alias Electric.Shapes.Shape

  @inspector Support.StubInspector.new(
               tables: ["parent", "child"],
               columns: [
                 %{name: "id", type: "int8", pk_position: 0, type_id: {20, 1}},
                 %{name: "value", type: "text", pk_position: nil, type_id: {28, 1}},
                 %{name: "parent_id", type: "int8", pk_position: nil, type_id: {20, 1}},
                 %{name: "name", type: "text", pk_position: nil, type_id: {28, 1}}
               ]
             )

  describe "Steady handler" do
    test "converts transactions against the current subquery view" do
      handler = new_handler(subquery_view: MapSet.new([1]))

      assert {:ok, %Steady{}, plan} =
               EventHandler.handle_event(
                 handler,
                 txn(50, [child_insert("1", "1"), child_insert("2", "2")])
               )

      assert %Plan{
               log_ops: [
                 %LogOp.AppendChanges{
                   changes: [%Changes.NewRecord{record: %{"id" => "1"}, last?: true}]
                 }
               ]
             } = plan
    end

    test "negated subquery turns dependency move-in into an outer move-out" do
      handler = new_handler(shape: negated_shape())
      dep_handle = dep_handle(handler)

      assert {:ok, %Steady{views: %{["$sublink", "0"] => view}} = _handler, plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert view == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{
                   message: %{headers: %{event: "move-out", patterns: [%{pos: 0}]}}
                 }
               ]
             } = plan
    end

    test "negated subquery turns dependency move-out into a buffered outer move-in" do
      handler = new_handler(shape: negated_shape(), subquery_view: MapSet.new([1]))
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [], move_out: [{1, "1"}]}}
               )

      assert %Plan{effects: [%Effect.SubscribeGlobalLsn{}, %Effect.StartMoveInQuery{}]} = plan

      assert %Buffering{
               views_before_move: %{["$sublink", "0"] => before_view},
               views_after_move: %{["$sublink", "0"] => after_view}
             } = handler

      assert before_view == MapSet.new([1])
      assert after_view == MapSet.new()

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 150, []}})

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      assert {:ok, %Steady{views: %{["$sublink", "0"] => view}}, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      assert view == MapSet.new()

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]}
               ]
             } = plan
    end

    test "splices buffered transactions around the snapshot visibility boundary" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler,
              %Plan{
                effects: [
                  %Effect.AddToSubqueryIndex{dep_index: 0, values: [{1, "1"}]},
                  %Effect.SubscribeGlobalLsn{},
                  %Effect.StartMoveInQuery{}
                ]
              }} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(50, [child_insert("10", "1")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 150, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(150, [child_insert("11", "1")]))

      query_row = child_insert("99", "1")

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [query_row], lsn(10)}
               )

      assert views[["$sublink", "0"]] == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]},
                 %LogOp.AppendChanges{
                   changes: [%Changes.NewRecord{record: %{"id" => "11"}, last?: true}]
                 }
               ]
             } = plan
    end

    test "splices move-in query rows between emitted pre and post boundary changes" do
      handler = new_handler(subquery_view: MapSet.new([1]))
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{2, "2"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(50, [child_insert("10", "1")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 150, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(150, [child_insert("11", "2")]))

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "2")], lsn(10)}
               )

      assert views[["$sublink", "0"]] == MapSet.new([1, 2])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendChanges{
                   changes: [%Changes.NewRecord{record: %{"id" => "10"}}]
                 },
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]},
                 %LogOp.AppendChanges{
                   changes: [%Changes.NewRecord{record: %{"id" => "11"}, last?: true}]
                 }
               ]
             } = plan
    end

    test "splices updates that become a delete before the boundary and an insert after it" do
      handler = new_handler(subquery_view: MapSet.new([1]))
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{2, "2"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(50, [child_update("10", "1", "2")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(150, [child_update("11", "3", "2")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 150, []}})

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "2")], lsn(10)}
               )

      assert views[["$sublink", "0"]] == MapSet.new([1, 2])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendChanges{
                   changes: [%Changes.DeletedRecord{old_record: %{"id" => "10"}}]
                 },
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]},
                 %LogOp.AppendChanges{
                   changes: [%Changes.NewRecord{record: %{"id" => "11"}, last?: true}]
                 }
               ]
             } = plan
    end

    test "uses lsn updates to splice at the current buffer tail" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(120, [child_insert("10", "1")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 300, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(20)}
               )

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(20))

      assert views[["$sublink", "0"]] == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]}
               ]
             } = plan
    end

    test "waits for an lsn update even when the move-in query completes with an empty buffer" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 300, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(20)}
               )

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(20))

      assert views[["$sublink", "0"]] == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]}
               ],
               effects: [%Effect.UnsubscribeGlobalLsn{}]
             } = plan
    end

    test "uses an lsn update that arrived before the move-in query completed" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 300, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(20))

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(20)}
               )

      assert views[["$sublink", "0"]] == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]}
               ]
             } = plan
    end

    test "keeps the newest seen lsn when an older update arrives later" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 300, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(20))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(20)}
               )

      assert views[["$sublink", "0"]] == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]}
               ]
             } = plan
    end

    test "defers queued move outs until after splice and starts the next move in" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{2, "2"}], move_out: [{1, "1"}]}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 200, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      assert {:ok, %Buffering{} = handler, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      assert %Buffering{
               move_in_values: [{2, "2"}],
               views_before_move: views_before,
               views_after_move: views_after
             } = handler

      assert views_before[["$sublink", "0"]] == MapSet.new()
      assert views_after[["$sublink", "0"]] == MapSet.new([2])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]},
                 %LogOp.AppendControl{
                   message: %{headers: %{event: "move-out", patterns: [%{pos: 0}]}}
                 }
               ],
               effects: [
                 %Effect.RemoveFromSubqueryIndex{dep_index: 0, values: [{1, "1"}]},
                 %Effect.AddToSubqueryIndex{dep_index: 0, values: [{2, "2"}]},
                 %Effect.StartMoveInQuery{}
               ]
             } = plan
    end

    test "chained move-in resolves without needing a new lsn broadcast" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{2, "2"}], move_out: [{1, "1"}]}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 200, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      # First splice completes, second move-in starts
      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      # Second move-in resolves with no further lsn broadcasts
      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {200, 300, []}})

      assert {:ok, %Steady{views: views}, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("98", "2")], lsn(10)}
               )

      assert views[["$sublink", "0"]] == MapSet.new([2])
    end

    test "applies a queued move out for the active move-in value after splice" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [], move_out: [{1, "1"}]}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 200, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      assert views[["$sublink", "0"]] == MapSet.new()

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]},
                 %LogOp.AppendControl{
                   message: %{headers: %{event: "move-out", patterns: [%{pos: 0}]}}
                 }
               ]
             } = plan
    end

    test "batches consecutive move ins into a single active move in" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle,
                  %{move_in: [{1, "1"}, {2, "2"}], move_out: []}}
               )

      assert %Buffering{
               move_in_values: [{1, "1"}, {2, "2"}],
               views_before_move: views_before,
               views_after_move: views_after
             } = handler

      assert views_before[["$sublink", "0"]] == MapSet.new()
      assert views_after[["$sublink", "0"]] == MapSet.new([1, 2])
    end

    test "cancels pending inverse ops while buffering" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{2, "2"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [], move_out: [{2, "2"}]}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 200, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      assert views[["$sublink", "0"]] == MapSet.new([1])

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]}
               ]
             } = plan
    end

    test "merges queued move outs into a single control message after splice" do
      handler = new_handler(subquery_view: MapSet.new([2]))
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [], move_out: [{1, "1"}]}}
               )

      assert {:ok, %Buffering{} = handler, %Plan{}} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [], move_out: [{2, "2"}]}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 200, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      assert {:ok, %Steady{views: views}, plan} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))

      assert views[["$sublink", "0"]] == MapSet.new()

      assert %Plan{
               log_ops: [
                 %LogOp.AppendControl{message: %{headers: %{event: "move-in"}}},
                 %LogOp.AppendMoveInSnapshot{rows: [%Changes.NewRecord{record: %{"id" => "99"}}]},
                 %LogOp.AppendControl{
                   message: %{headers: %{event: "move-out", patterns: patterns}}
                 }
               ]
             } = plan

      assert length(patterns) == 2
    end

    test "returns {:stop, :buffer_overflow} when buffered transactions exceed the limit" do
      handler = new_handler(buffer_max_transactions: 3)
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(50, [child_insert("1", "1")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(51, [child_insert("2", "1")]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(52, [child_insert("3", "1")]))

      assert {:stop, :buffer_overflow} =
               EventHandler.handle_event(handler, txn(53, [child_insert("4", "1")]))
    end

    test "stops on TruncatedRelation while steady" do
      handler = new_handler(subquery_view: MapSet.new([1]))

      assert {:stop, {:truncate, 1}} =
               EventHandler.handle_event(handler, txn(1, [child_truncate()]))
    end

    test "stops on TruncatedRelation while buffering once splice completes" do
      handler = new_handler()
      dep_handle = dep_handle(handler)

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
               )

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, txn(50, [child_truncate()]))

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 150, []}})

      assert {:ok, %Buffering{} = handler, _plan} =
               EventHandler.handle_event(
                 handler,
                 {:query_move_in_complete, [child_insert("99", "1")], lsn(10)}
               )

      assert {:stop, {:truncate, 50}} =
               EventHandler.handle_event(handler, global_last_seen_lsn(10))
    end

    test "raises on dependency handle mismatch" do
      assert_raise ArgumentError, ~r/unexpected dependency handle/, fn ->
        new_handler()
        |> EventHandler.handle_event(
          {:materializer_changes, "wrong", %{move_in: [], move_out: []}}
        )
      end
    end

    test "raises on query callbacks while steady" do
      handler = new_handler()

      assert_raise ArgumentError, ~r/no move-in is buffering/, fn ->
        EventHandler.handle_event(handler, {:pg_snapshot_known, {100, 200, []}})
      end

      assert_raise ArgumentError, ~r/no move-in is buffering/, fn ->
        EventHandler.handle_event(handler, {:query_move_in_complete, [], lsn(1)})
      end
    end
  end

  describe "Default handler" do
    test "returns plan with ack for empty transaction" do
      handler = %EventHandler.Default{
        shape: simple_shape(),
        stack_id: "stack-id",
        shape_handle: "shape-handle"
      }

      txn = %Transaction{
        xid: 1,
        changes: [],
        num_changes: 0,
        lsn: lsn(1),
        last_log_offset: Electric.Replication.LogOffset.new(lsn(1), 0)
      }

      assert {:ok, %EventHandler.Default{}, %Plan{ack_source_offset: offset}} =
               EventHandler.handle_event(handler, txn)

      assert offset != nil
    end

    test "ignores global_last_seen_lsn" do
      handler = %EventHandler.Default{
        shape: simple_shape(),
        stack_id: "stack-id",
        shape_handle: "shape-handle"
      }

      assert {:ok, %EventHandler.Default{}, %Plan{log_ops: [], effects: []}} =
               EventHandler.handle_event(handler, {:global_last_seen_lsn, 42})
    end

    test "stops on TruncatedRelation" do
      handler = %EventHandler.Default{
        shape: simple_shape(),
        stack_id: "stack-id",
        shape_handle: "shape-handle"
      }

      assert {:stop, {:truncate, 1}} =
               EventHandler.handle_event(handler, txn(1, [child_truncate()]))
    end
  end

  describe "UnsupportedSubquery handler" do
    test "stops on materializer changes" do
      handler = %EventHandler.UnsupportedSubquery{
        shape: simple_shape(),
        stack_id: "stack-id",
        shape_handle: "shape-handle"
      }

      assert {:stop, :unsupported_subquery} =
               EventHandler.handle_event(
                 handler,
                 {:materializer_changes, "dep", %{move_in: [{1, "1"}], move_out: []}}
               )
    end

    test "stops on TruncatedRelation" do
      handler = %EventHandler.UnsupportedSubquery{
        shape: simple_shape(),
        stack_id: "stack-id",
        shape_handle: "shape-handle"
      }

      assert {:stop, {:truncate, 1}} =
               EventHandler.handle_event(handler, txn(1, [child_truncate()]))
    end
  end

  # -- Helpers --

  defp new_handler(opts \\ []) do
    shape = Keyword.get(opts, :shape, shape())
    {:ok, dnf_plan} = DnfPlan.compile(shape)
    dep_handle = hd(shape.shape_dependencies_handles)

    %Steady{
      shape: shape,
      stack_id: "stack-id",
      shape_handle: "shape-handle",
      dnf_plan: dnf_plan,
      views: %{["$sublink", "0"] => Keyword.get(opts, :subquery_view, MapSet.new())},
      dependency_handle_to_ref: %{dep_handle => {0, ["$sublink", "0"]}},
      buffer_max_transactions: Keyword.get(opts, :buffer_max_transactions, 1000)
    }
  end

  defp dep_handle(handler) do
    handler.dependency_handle_to_ref |> Map.keys() |> hd()
  end

  defp shape do
    Shape.new!("child",
      where: "parent_id IN (SELECT id FROM public.parent WHERE value = 'keep')",
      inspector: @inspector,
      feature_flags: ["allow_subqueries"]
    )
    |> fill_handles()
  end

  defp negated_shape do
    Shape.new!("child",
      where: "parent_id NOT IN (SELECT id FROM public.parent WHERE value = 'keep')",
      inspector: @inspector,
      feature_flags: ["allow_subqueries"]
    )
    |> fill_handles()
  end

  defp simple_shape do
    Shape.new!("child", inspector: @inspector)
  end

  defp fill_handles(shape) do
    filled_deps = Enum.map(shape.shape_dependencies, &fill_handles/1)
    handles = Enum.map(filled_deps, &Shape.generate_id/1)
    %{shape | shape_dependencies: filled_deps, shape_dependencies_handles: handles}
  end

  defp txn(xid, changes) do
    %Transaction{xid: xid, changes: changes, num_changes: length(changes), lsn: lsn(xid)}
  end

  defp lsn(value), do: Lsn.from_integer(value)
  defp global_last_seen_lsn(value), do: {:global_last_seen_lsn, value}

  defp child_insert(id, parent_id) do
    %Changes.NewRecord{
      relation: {"public", "child"},
      record: %{"id" => id, "parent_id" => parent_id, "name" => "child-#{id}"}
    }
    |> Changes.fill_key(["id"])
  end

  defp child_truncate do
    %Changes.TruncatedRelation{relation: {"public", "child"}}
  end

  defp child_update(id, old_parent_id, new_parent_id) do
    Changes.UpdatedRecord.new(
      relation: {"public", "child"},
      old_record: %{"id" => id, "parent_id" => old_parent_id, "name" => "child-#{id}-old"},
      record: %{"id" => id, "parent_id" => new_parent_id, "name" => "child-#{id}-new"}
    )
    |> Changes.fill_key(["id"])
  end
end
