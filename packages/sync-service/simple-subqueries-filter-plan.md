# Implementation Plan: Simple Subqueries Filter

Related:
- `./simple-subqueries-filter.md`
- `./simple-subqueries.md`
- `./simple-subqueries-with-dnf-plan.md`
- `./finish-filter-plan.md`

## Goal

Replace the old "route every subquery shape on root-table changes" behaviour
with an ETS-backed reverse index that gives `Shapes.Filter` a small candidate
set, while keeping the existing splice/buffering correctness model for
subquery moves.

## Status: Implementation Complete

All six implementation stages have been landed. The core reverse-index design
is live and the legacy always-route path has been removed.

### What Was Built

1. **`Electric.Shapes.Filter.SubqueryIndex`** — stack-scoped ETS table storing
   candidate lookup entries, exact membership entries, position metadata,
   fallback state, and per-shape teardown metadata.

2. **`Filter.add_shape/3`** compiles a `DnfPlan`, extracts indexable subquery
   positions, and registers them in the `SubqueryIndex`. Non-indexable shapes
   are registered as fallback shapes.

3. **Consumer runtime** (`Consumer.initialize_subquery_runtime/1`) seeds the
   reverse index from current dependency views on startup, then maintains it
   via `update_subquery_index_from_state_change/3` as dependency views move.

4. **Callback-based `WhereClause` evaluation** — filter-side exact verification
   uses `SubqueryIndex.member?/3` instead of loading full `MapSet` views.

5. **`Filter.shapes_affected_by_record/3`** uses reverse-index candidates plus
   exact verification via `WhereCondition` and the callback-backed
   `other_shapes` path.

6. **Legacy always-route path removed** — the unconditional
   `subquery_shape_ids_for_table/2` union is gone. Only the conservative
   fallback set remains for startup/restore and unsupported positions.

## Canonical Design

The reverse index is the single runtime truth for filter-side subquery
membership. There is no separate "routing projection" module.

- The reverse index stores positive membership (actual subquery view values).
- For positive predicates, candidates come from matching membership rows.
- For negated predicates, candidates come from registered negated shapes for
  the position minus the matching membership rows (complement at read time).
- During buffering, the index stores a conservative visibility image:
  - positive dependency: `before ∪ after`
  - negated dependency: `before ∩ after`
- Exact final inclusion for streamed changes belongs to
  `Shape.convert_change/3`.

This design was chosen over the originally proposed split-state approach
(separate exact membership and routing projection) because:

- it keeps one runtime representation instead of two coupled ones
- it preserves the safety property: oversend is fine, undersend is not
- it avoids synchronization bugs between "exact" and "routing-only" state

## ETS Storage Shape

- candidate lookup: `{{root_table, position_id, typed_value}, true}`
- exact membership: `{{:membership, shape_handle, subquery_ref, typed_value}, true}`
- position metadata: `{{:position_meta, root_table, position_id}, %{ast, dependency_index, subquery_ref, polarity}}`
- table positions: `{{:table_position, root_table}, position_id}`
- shape positions: `{{:shape_positions, shape_handle}, [position_id, ...]}`
- fallback: `{{:fallback, root_table, shape_handle}, true}`

## Remaining Work

See `./finish-filter-plan.md` for the detailed remaining task list. In summary:

1. Fill missing filter unit coverage (negation, repeated positions, composite
   keys, LIKE+subquery callback path, unsupported fallback).
2. Add direct `SubqueryIndex` ETS lifecycle tests.
3. Add process-level consumer index mutation tests.
4. Prove restore/startup safety with explicit tests.
5. Add end-to-end integration regressions (negated moves, repeated positions).

## Key Modules

- `lib/electric/shapes/filter/subquery_index.ex` — reverse index storage and API
- `lib/electric/shapes/filter/indexes/subquery_index.ex` — ties reverse-index
  candidates into the `WhereCondition` tree
- `lib/electric/shapes/filter.ex` — shape registration and routing
- `lib/electric/shapes/consumer.ex` — seeds and maintains index from runtime
- `lib/electric/shapes/where_clause.ex` — callback-based exact verification
- `test/electric/shapes/filter_test.exs` — filter unit tests
- `test/electric/shapes/consumer/subqueries_test.exs` — subquery state machine tests
- `test/integration/` — end-to-end integration tests
