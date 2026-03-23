# Implementation Plan: Simple Subqueries Filter

Related:
- `./simple-subqueries-filter.md`
- `./simple-subqueries.md`
- `./simple-subqueries-with-dnf-plan.md`

## Goal

Replace the current "route every subquery shape on root-table changes" behaviour
with an ETS-backed reverse index that gives `Shapes.Filter` a small candidate
set, while keeping the existing splice/buffering correctness model for
subquery moves.

## Current Baseline

- `Filter.add_shape/3` already adds subquery shapes into `WhereCondition`, but
  `Filter.shapes_affected_by_record/3` also unions in
  `subquery_shape_ids_for_table/2`, so every subquery shape for the root table
  is routed for every root-table row change.
- That `subquery_shapes_table` path is a temporary oversend hack, not the
  desired fallback design. It currently oversends even after startup for shapes
  whose root-table predicate should reject the row, including non-optimisable
  `other_shapes` cases such as `OR + subquery`.
- `WhereCondition.other_shapes_affected/4` still evaluates subqueries by
  calling `WhereClause.includes_record?/3` with `refs_fun.(shape)`, which means
  filter-side evaluation needs access to full subquery views.
- `ShapeLogCollector` no longer wires `Materializer.get_all_as_refs/2` into the
  production `EventRouter`, so the old `refs_fun` path is no longer a viable
  runtime answer for exact filter-side subquery checks. The reverse-index
  callback path is required to remove the oversend hack safely.
- The consumer subquery runtime already has the exact view timeline we need:
  `Steady.views`, `Buffering.views_before_move`, and `Buffering.views_after_move`.
- `DnfPlan` already preserves the per-position metadata that matters for
  subqueries, including repeated occurrences of the same dependency and
  negation. That is a better source of filter metadata than the legacy
  `shape.subquery_comparison_expressions` map.

## Design Choice

The reverse index should store actual subquery membership, not the complement.

Concretely:

- for a positive predicate, candidates come from the matching membership rows
- for a negated predicate, candidates come from the registered negated shapes
  for that position minus the matching membership rows

That is the key refinement to the proposal in
`simple-subqueries-filter.md`. It keeps the ETS data structure representable
and still yields the same safe candidate-set semantics during move buffering.

## Runtime Shape

We need three distinct things:

1. static metadata for each subquery position on a root table
2. dynamic membership entries that consumers update as their dependency views
   move
3. a conservative fallback for shapes whose reverse-index state is not ready
   yet

## Stage 1: Add a Stack-Scoped Reverse Index Runtime

Create a new module, for example `Electric.Shapes.Filter.SubqueryIndex`, with a
named public ETS table per stack.

Suggested storage shape:

- candidate lookup entries:
  - `{{root_table, position_id, typed_value}, shape_handle} -> true`
- exact membership entries for callback-based evaluation:
  - `{{shape_handle, subquery_ref, typed_value}, true}`
- per-position metadata:
  - `{root_table, position_id} -> %{expr: Expr.t(), dependency_index: non_neg_integer(), subquery_ref: [String.t()], polarity: :positive | :negated}`
- per-position registered handles:
  - `{{root_table, position_id, :positive}, shape_handle} -> true`
  - `{{root_table, position_id, :negated}, shape_handle} -> true`
- per-shape position metadata for teardown:
  - `{shape_handle, :positions} -> [{root_table, position_id}, ...]`

Notes:

- `position_id` should come from `DnfPlan` position metadata, not from
  `shape.subquery_comparison_expressions`, because repeated dependency
  occurrences can share a dependency handle but still need distinct filter
  lookups.
- exact membership should be keyed by canonical `subquery_ref` / dependency
  index, not by `position_id`. `WhereClause` evaluation only sees the
  canonicalized sublink refs in the expression AST, so the callback can answer
  "is this value in this shape's current dependency view?" but it does not know
  which DNF position triggered the check.
- The table should be initialized in a stack-owned bootstrap path such as
  `ShapeLogCollector.init/1`, not lazily inside a consumer, so the router and
  the consumers agree on the table name from startup onward.

## Stage 2: Register Static Position Metadata in the Filter

Touch points:

- `lib/electric/shapes/filter.ex`
- `lib/electric/shapes/dnf_plan.ex` (read-only dependency)
- new `lib/electric/shapes/filter/subquery_index.ex`

On `Filter.add_shape/3`:

- detect shapes with dependencies
- compile `DnfPlan` for those shapes
- extract every subquery position that can be evaluated from the root-table
  record
- register its static metadata and shape-handle membership in the
  `SubqueryIndex`

On `Filter.remove_shape/3`:

- unregister the shape from the static position metadata
- delete all reverse-index rows for the shape

Important fallback:

- keep a conservative "not ready yet" set for subquery shapes
- `restore_shapes` currently adds shapes to the router before their consumer
  exists
- until a consumer has seeded its dynamic membership rows, the filter must
  continue routing that shape conservatively
- once a shape is ready, this fallback must stop oversending it; readiness
  fallback is only for startup/restore and unsupported positions, not for
  steady-state root-table routing

That means the current `subquery_shapes_table` should not disappear
immediately. It should become a temporary "fallback subquery shapes" table and
only be retired once readiness handoff exists.

## Stage 3: Seed and Maintain Dynamic Membership from the Consumer Runtime

Touch points:

- `lib/electric/shapes/consumer.ex`
- `lib/electric/shapes/consumer/subqueries.ex`
- `lib/electric/shapes/consumer/subqueries/steady.ex`
- `lib/electric/shapes/consumer/subqueries/buffering.ex`
- new pure helper such as
  `lib/electric/shapes/filter/subquery_index_projection.ex`

Architecture note:

- keep the current split where `Subqueries.handle_event/2` is pure and returns
  actions, and `Consumer.apply_subquery_event/3` is the place that performs
  ETS writes / async queries / log writes
- do not have `Steady` or `Buffering` write into the reverse index directly
- instead, add a new action shape such as `{:subquery_index, ops}` or similar,
  and let the consumer execute those ops after applying the subquery state
  transition

Add reverse-index state to the subquery runtime:

- table name or module access
- the list of subquery positions for the outer shape
- enough metadata to map dependency-index changes onto position updates
- two logical projections:
  - exact subquery views already kept in memory by the state machine
  - a routing projection materialized into the filter index

The routing projection is what should drive `Filter` candidate lookup:

- in steady state, routing projection = current exact view
- while buffering one dependency move:
  - positive positions use `before ∪ after`
  - negated positions use `before ∩ after` as the matched-membership set that
    the filter subtracts from `all_negated_handles(position)`

That logic is sufficiently subtle that it should live in its own pure helper
module rather than being open-coded across `Steady`, `Buffering`, and
`Consumer`.

During `initialize_subquery_runtime/1`:

- compile the `DnfPlan`
- load the current dependency views from materializers as today
- seed reverse-index membership rows from those views before the shape is
  treated as "ready" for indexed routing
- seed the routing projection by diffing from an empty projection and emitting
  reverse-index ops through the normal action path

For newly created shapes:

- seed the reverse index before `ShapeLogCollector.add_shape/4` makes the shape
  active in the router, so there is no under-routing window

For restored shapes:

- register them conservatively during `restore_shapes`
- after the consumer seeds its membership rows, send a small readiness message
  back to the `ShapeLogCollector` / `EventRouter` so the shape can leave the
  conservative fallback set

During steady-state dependency moves:

- update the in-memory views exactly as today
- compute the routing-projection delta in the pure helper
- emit reverse-index ops as actions
- let `Consumer.apply_subquery_event/3` execute those ops imperatively

During buffering:

- do not think in terms of two separate filter-side evaluations
- buffering has two subquery views, `views_before_move` and
  `views_after_move`, but the filter should collapse them into one
  conservative routing projection
- the pure helper should own that derivation and emit the diff from:
  - steady exact view -> buffering conservative projection
  - buffering conservative projection -> next steady exact view after splice
- queued dependency moves should continue to be modelled exactly as today in
  the subquery state machine; the projection helper only cares about the
  active routing image before and after each state transition

For the first indexed slice:

- candidate lookup can use the buffering routing projection
- use the index to shrink the candidate set
- do not exact-reject actively buffering shapes in `Filter`; oversending is
  acceptable, undersending is not
- rely on `Shape.convert_change/3` as the authoritative final filter for
  buffered transactions

Because the ETS table stores positive membership, negation needs no special
write-path logic. Negated candidate sets are derived by complement at read
time.

On teardown:

- remove all reverse-index rows for the shape when the shape is cleaned up or
  removed from the router

## Stage 4: Use the Reverse Index in `Filter.affected_shapes/2`

Touch points:

- `lib/electric/shapes/filter.ex`
- new `lib/electric/shapes/filter/subquery_index.ex`

Replace the unconditional subquery union in
`Filter.shapes_affected_by_record/3` with:

1. `WhereCondition.affected_shapes/3`
2. reverse-index candidates for subquery positions on the table
3. exact verification of steady-state candidates, with buffering candidates
   allowed to oversend

Reverse-index lookup flow:

- enumerate registered subquery positions for the root table
- evaluate the left-hand comparison expression against the incoming record
- look up matching positive-membership rows
- derive:
  - positive candidates directly from the lookup
  - negated candidates from `all_negated_handles(position) - matched_handles(position)`
- union all candidate handles across positions

For the first implementation:

- steady-state candidate verification should be done by evaluating the full
  shape predicate for each candidate shape, not by trying to fold subquery
  lookups into the `WhereCondition` tree immediately
- buffering shapes should use the conservative routing projection and may
  oversend through to `Shape.convert_change/3`

That is the lowest-risk slice:

- it removes the worst over-routing
- it reuses the exact predicate semantics we already have
- it keeps the existing equality/inclusion tree untouched
- it restores correctness for non-optimisable `other_shapes` predicates, so the
  current skipped `OR + subquery` regression can be re-enabled instead of being
  masked by always-route behaviour

If this proves too expensive in practice, we can later add a real subquery
index operation to `WhereCondition.optimise_where/1`, but that should be a
follow-up, not part of the first slice.

## Stage 5: Add Callback-Based Subquery Evaluation to `WhereClause`

Touch points:

- `lib/electric/shapes/where_clause.ex`
- `lib/electric/replication/eval/runner.ex` or `lib/pg_interop/sublink.ex`

Do not replace the existing refs-map path used by `Shape.convert_change/3`.
That path still needs full subquery views for exact change conversion.

Instead:

- keep the current `includes_record?/3` behaviour for conversion code
- add a callback-based variant for filter-side exact verification

Suggested API shape:

- `includes_record?(where, record, extra_refs, subquery_member?)`
- or a distinct helper such as
  `includes_record_with_subquery_membership?(where, record, subquery_member?)`

The callback should look like:

- `fn subquery_ref, typed_value -> boolean end`

That `subquery_ref` is the canonical dependency ref from the validated WHERE
clause, for example `["$sublink", "0"]`, not a DNF `position_id`.

That split is intentional:

- candidate routing needs `position_id`, because repeated occurrences of the
  same dependency can appear in different positions and compare against
  different root-table columns
- exact `WhereClause` verification only needs canonical dependency membership,
  because the AST has already been rewritten to shared dependency refs

Implementation options:

- extend `PgInterop.Sublink.member?/2` to accept a wrapper value that delegates
  to the callback
- or special-case `sublink_membership_check` execution in `Runner`

The important thing is that filter-side verification can ask:

- "does this specific shape currently contain this typed value for this
  canonical subquery ref / dependency?"

using the reverse index, without loading full `MapSet` views into the filter.
This is also the production replacement for the old `refs_fun`-backed filter
checks; after the always-route hack is removed, filter verification must work
without `ShapeLogCollector` materializer refs.

## Stage 6: Remove the Legacy Always-Route Path

Once the reverse-index path is green:

- retire the unconditional `subquery_shape_ids_for_table/2` union for
  root-table record changes
- narrow `subquery_shapes_table` to only the conservative startup fallback, or
  remove it completely if readiness is explicit
- simplify `all_shape_ids/1` and `shape_ids_for_table/2` so they do not depend
  on duplicated subquery shape bookkeeping
- re-enable any regression tests currently skipped because the oversend hack
  masks false positives

Keep the existing safety valve:

- if filter-side evaluation crashes or cannot determine the result, return all
  shapes for safety

Also keep a conservative fallback for unsupported subquery positions:

- if a shape's subquery test expression cannot be evaluated from a root-table
  record, leave that shape on the fallback routing path instead of partially
  indexing it
- buffering shapes likewise may oversend through to `Shape.convert_change/3`;
  the routing projection exists to avoid undersend, not to make buffering exact

## Suggested Test Plan

### Filter unit tests

Extend `test/electric/shapes/filter_test.exs` to cover:

- positive single-column subquery routing
- non-matching values no longer route the shape
- `field = const AND subquery` still verifies the row predicate after candidate
  lookup
- re-enable the current skipped `OR + subquery` regression and assert that a
  non-matching root-table row is not routed just because the shape has
  dependencies
- `LIKE` + subquery in `other_shapes` uses the callback path instead of full
  `refs_fun` views
- multiple shapes sharing a value
- multiple shapes with different values
- negated subquery candidate derivation by complement
- repeated dependency with two positions:
  - `a IN sq OR b IN sq`
- composite-key subquery positions
- fallback behaviour for unsupported positions
- `remove_shape/3` cleanup of ETS entries

### Consumer / subquery-runtime tests

Extend `test/electric/shapes/consumer/subqueries_test.exs` to cover:

- initial seeding of membership rows from current dependency views
- steady `move_in` and `move_out` updates to the reverse index
- buffering updates the reverse index at move start
- readiness handoff for restored shapes
- teardown removes reverse-index rows
- negated shapes produce the expected candidate visibility without special
  write-time polarity handling

Add focused unit tests for the new projection helper, for example in
`test/electric/shapes/filter/subquery_index_projection_test.exs`, covering:

- steady exact view -> routing projection
- steady -> buffering projection for positive positions (`before ∪ after`)
- steady -> buffering projection for negated positions (`before ∩ after`)
- buffering -> steady projection after splice
- repeated positions sharing one dependency
- emitted add/remove ops for seed, move, and teardown

### Integration tests

Add or extend integration coverage for:

- root-table changes no longer waking unrelated subquery shapes
- `AND` + subquery mixed predicates
- repeated dependency positions
- negated subquery move-out / move-in regressions
- stack restart / shape restore preserving conservative correctness until
  consumers reseed the reverse index

## Recommended Delivery Order

1. Add `SubqueryIndex` storage and static registration.
2. Add callback-based `WhereClause` evaluation.
3. Seed and update dynamic membership from the consumer runtime.
4. Add readiness handoff for restored shapes.
5. Switch `Filter.shapes_affected_by_record/3` to reverse-index candidates plus
   exact verification.
6. Remove the legacy always-route path once tests are green.

## Expected Touch Points

- `lib/electric/shapes/filter.ex`
- `lib/electric/shapes/filter/where_condition.ex`
- `lib/electric/shapes/where_clause.ex`
- `lib/electric/shapes/consumer.ex`
- `lib/electric/shapes/consumer/subqueries.ex`
- `lib/electric/shapes/consumer/subqueries/steady.ex`
- `lib/electric/shapes/consumer/subqueries/buffering.ex`
- `lib/electric/replication/shape_log_collector.ex`
- new `lib/electric/shapes/filter/subquery_index.ex`
- new `lib/electric/shapes/filter/subquery_index_projection.ex`
- `test/electric/shapes/filter_test.exs`
- `test/electric/shapes/consumer/subqueries_test.exs`
- `test/electric/shapes/filter/subquery_index_projection_test.exs`
- relevant integration tests under `test/integration/`
