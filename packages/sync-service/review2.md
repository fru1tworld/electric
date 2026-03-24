# Module Design Review: `rob/simple-subqueries-with-dnf`

## Summary

This branch adds DNF-based subquery support: decomposing WHERE clauses into Disjunctive Normal Form, tracking per-position active conditions, and handling move-in/move-out via a state machine. The module structure is generally well-thought-out. Below are observations and suggestions focused on interfaces and responsibilities.

---

## What's Working Well

1. **StateMachine protocol** (`Subqueries.StateMachine`) — Using a protocol to dispatch `handle_event` across `Steady`, `Buffering`, and `NoSubqueries` is clean. The state machine pattern keeps the Consumer GenServer simple: it just calls `Subqueries.handle_event` and interprets the resulting actions.

2. **DnfPlan as a pure data module** — `DnfPlan` is a well-scoped compilation unit. It takes a shape, produces an immutable plan struct, and provides pure functions to query it. No process, no side effects. This is easy to test and reason about.

3. **MoveQueue** — Single-responsibility, well-defined interface (`new/0`, `enqueue/4`, `pop_next/1`), with deduplication/redundancy elimination contained internally. Clean design.

4. **Decomposer** — Pure function that takes an AST and returns a decomposition. Well-documented with examples. The `@max_disjuncts` limit is a good safety valve.

5. **SqlGenerator** — Precedence-aware SQL generation with a clear, exhaustive pattern match. The catch-all `raise` ensures unsupported nodes fail early at shape creation time.

---

## Design Issues & Suggestions

### 1. `DnfPlan` has mixed responsibilities

**Current:** `DnfPlan` does three distinct things:
- **Compilation** (decompose WHERE → plan struct)
- **Runtime evaluation** (`get_row_metadata`, `compute_active_conditions`, `compute_tags`)
- **SQL generation** (`move_in_where_clause`, `active_conditions_sql`, `tags_sql`, `active_conditions_sql_for_views`)

At 661 lines, it's the largest new module. The runtime evaluation functions (`get_row_metadata`) reach into `Subqueries` for hashing, and the SQL generation functions have complex parameterized query building with `position_to_sql`.

**Suggestion:** Consider splitting into:
- `DnfPlan` — the struct + `compile/1` (pure data)
- `DnfPlan.Evaluator` or similar — runtime row evaluation (`get_row_metadata`, `compute_active_conditions`, `compute_tags`)
- `DnfPlan.SqlBuilder` — SQL generation for move-in queries, active_conditions, tags

This would make each piece independently testable and keep `DnfPlan` focused on the compilation step. The current `DnfPlan` module is doing work at three different stages of the pipeline (compile-time, query-time, and runtime evaluation), which makes it harder to reason about when each function is called.

### 2. `Subqueries` module is a hybrid facade + utility bag

**Current:** `Subqueries` serves as:
- A facade that wraps `StateMachine.handle_event` and adds flush/query-start logic
- A constructor (`new/1` returns `Steady.t()`)
- A utility module for hashing (`make_value_hash`, `namespace_value`, `null_sentinel`, `value_prefix`)
- A helper module for the Consumer (`query_move_in_async`, `convert_transaction`, `validate_dependency_handle!`)

**Issue:** The facade role is good, but it's doing too many things. The hashing utilities are referenced from `DnfPlan` (creating a circular dependency at the concept level — `DnfPlan` → `Subqueries` for hashing, `Subqueries` → `DnfPlan` for compilation). The `query_move_in_async` function takes a `consumer_state` map and reaches into its fields (`consumer_state.shape`, `consumer_state.stack_id`, etc.), coupling it to the Consumer's internal state shape.

**Suggestion:**
- Extract hashing to a small `Subqueries.Hashing` or `Subqueries.Tags` module. Both `DnfPlan` and `Subqueries` import from it. No circular dependency.
- Make `query_move_in_async` accept explicit parameters rather than reaching into the consumer state map. Or move it into the Consumer module where it already lives conceptually (it's called from `start_move_in_query/1` in Consumer).

### 3. Duplicated code between `Steady` and `Buffering`

`remove_move_values/2` and `add_move_values/2` (or `add_move_in_values/2`) are duplicated across `Steady` (lines 123-133) and `Buffering` (lines 218-236). These are private functions doing identical work.

**Suggestion:** Move them to `Subqueries` or `MoveQueue` as shared helpers.

### 4. `Buffering` struct + protocol impl in one file

`Buffering` defines the struct + its public functions AND the `StateMachine` protocol implementation in the same file (lines 1-237 for the module, 239-306 for the protocol impl). This is fine for small protocols, but the protocol impl here handles 5 event types with non-trivial logic.

The pattern of defining the struct in the module and the protocol impl at the bottom of the same file is reasonable for Elixir, but consider whether the protocol impl for `Buffering` is growing complex enough to warrant its own file for readability.

### 5. Consumer's `apply_subquery_event` is the most complex junction point

**Current:** `apply_subquery_event` (Consumer lines 897-956) is the bridge between the GenServer and the state machine. It:
1. Calls `Subqueries.handle_event`
2. Updates the subquery index from state changes
3. Iterates over actions (`store`, `control`, `start_move_in_query`, `truncate`, `shutdown`, `flush`)
4. Manages offset tracking and txn_offset_mapping

This is where all the complexity concentrates. The action types are defined as types in `Subqueries` (`sm_action`, `action`) but interpreted in Consumer. If you add a new action type, you modify `Subqueries` types AND `Consumer` reducer — classic shotgun surgery.

**Suggestion:** Consider making action interpretation explicit. Either:
- A function in `Subqueries` that converts actions into a simpler set of commands the Consumer can execute, or
- A behavior/callback that the Consumer implements for each action type

This would make the contract between the state machine and the Consumer more explicit.

### 6. `SubqueryIndex` (Filter module) vs `SubqueryIndex` (Filter.Indexes module) naming

There are two `SubqueryIndex` modules:
- `Electric.Shapes.Filter.SubqueryIndex` — The ETS-backed reverse index for routing
- `Electric.Shapes.Filter.Indexes.SubqueryIndex` — The WhereCondition tree node for subquery predicates

Having two modules named `SubqueryIndex` in adjacent namespaces is confusing. The `Filter.Indexes.SubqueryIndex` is really a `SubqueryConditionNode` or similar — it's a node type in the WhereCondition tree, not an "index" in the same sense.

**Suggestion:** Rename `Filter.Indexes.SubqueryIndex` to `Filter.Indexes.SubqueryCondition` or `Filter.Indexes.SubqueryNode` to distinguish it from the actual reverse index.

### 7. `persistent_term` for SubqueryIndex discovery

`SubqueryIndex.new/1` stores the ETS table ref in `persistent_term` keyed by `{__MODULE__, stack_id}`, and consumers look it up via `for_stack/1`. This works but has no cleanup path — if the Filter process dies and restarts, the old ETS table ref stays in persistent_term (pointing to a dead table). The `new/1` call will overwrite it, but there's a window where consumers could get a stale ref.

This might be fine in practice given the supervision tree, but worth noting.

### 8. The `dep_index` derivation pattern is fragile

Throughout the code, dependency indices are derived from subquery ref paths:
```elixir
dep_index = ref |> List.last() |> String.to_integer()
```

This appears in `DnfPlan.extract_subquery_info`, `Consumer.seed_subquery_index`, `Consumer.do_update_subquery_index`, and `Steady.dep_ref_for_index` (reverse lookup). The coupling between the string ref path format (`["$sublink", "0"]`) and integer indices is implicit and spread across modules.

**Suggestion:** Make this a single function in one place (e.g., `Subqueries.dep_index_from_ref/1`) and use it consistently.

### 9. `NoSubqueries` handles truncation but `Steady`/`Buffering` don't

`NoSubqueries.handle_event` checks for `TruncatedRelation` and returns `{:truncate, xid}`. The `Steady` and `Buffering` implementations don't — `convert_transaction` in `Subqueries` flat-maps through `Shape.convert_change` which silently drops truncations. If a truncation arrives while in `Steady` or `Buffering` state for a subquery shape, it won't be handled.

This might be intentional (subquery shapes may not need truncation handling?), but it's an asymmetry in the StateMachine contract that should at least be documented.

---

## Overall Assessment

The module decomposition is solid for a first cut of a complex feature. The state machine approach with protocol dispatch is the right pattern. The main theme of the suggestions is **tightening interfaces**: reducing the surface area of `DnfPlan`, making the Subqueries facade less of a utility bag, and making implicit contracts (dep_index derivation, action types) more explicit.

The code is well-typed with `@spec` annotations throughout, which is great. Test coverage from the diff looks comprehensive. The `Decomposer` and `SqlGenerator` are particularly clean — pure functions with clear inputs/outputs.
