## Shapes.Filter — Subquery Support via Reverse Index

For subqueries, the Shapes.Filter uses a reverse index backed by ETS
(`Electric.Shapes.Filter.SubqueryIndex`) that maps typed values to shape
handles. The index is stack-scoped and shared across all consumers.

When a change arrives, the filter evaluates the left-hand comparison expression
from each registered subquery position against the incoming record, looks up
matching candidate shapes in the reverse index, and verifies candidates against
the full `WhereCondition` for the table.

### Positive vs Negated Predicates

The index stores positive membership (the actual values in each shape's
subquery view).

- **Positive** (`x IN (SELECT ...)`): candidates are shapes whose membership
  contains the looked-up value.
- **Negated** (`x NOT IN (SELECT ...)`): candidates are all registered negated
  shapes for the position minus those whose membership contains the value
  (complement at read time).

### Integration with `WhereClause.includes_record?/3`

Shapes that cannot be fully indexed (for example because their `WHERE` clause
also has `LIKE` in it) end up in `other_shapes` and are iterated through using
`WhereClause.includes_record?/3` with a callback-based subquery membership
check.

Instead of passing a `refs` map containing the full subquery value set, the
filter passes a callback function `fn subquery_ref, typed_value -> boolean`
that delegates to `SubqueryIndex.member?/3`. The shape handle is captured in
the closure.

### Candidate filtering

The reverse index provides a set of _candidate_ shape handles. The Filter
must still verify each candidate against the full `WhereCondition` for that
table, because the `WhereCondition` tree may include non-subquery branches
that rule the shape out.

### Fallback routing

Shapes whose reverse-index state is not yet ready (e.g., restored shapes
before the consumer has reseeded) are registered as fallback shapes and
routed conservatively for all root-table changes. Once the consumer seeds
membership and calls `mark_ready/3`, the shape leaves the fallback set and
only routes via the index.

Shapes with unsupported subquery test expressions (e.g., function-wrapped
LHS that cannot be evaluated from a root-table record) also remain on the
fallback path permanently.

## Managing the Reverse Index

### Consumer independence

Each consumer manages the reverse index entries for its own shape
independently. Because the index is an ETS table, updates by one consumer
are immediately visible to the Filter running in the EventRouter process.

### Seeding

On startup (`Consumer.initialize_subquery_runtime/1`), the consumer loads
current dependency views and seeds membership entries via
`SubqueryIndex.seed_membership/6`, then calls `SubqueryIndex.mark_ready/3`
to clear the fallback flag.

### Move-ins (buffering)

While a move-in query is in flight we buffer changes. During buffering the
reverse index must be broad enough to capture changes relevant to _both_ the
pre-splice and post-splice views:

- **Positive dependency**: the index stores `before ∪ after`, so the consumer
  adds the moved-in value at the start of the move-in.
- **Negated dependency**: the index stores `before ∩ after` as the
  matched-membership set (which the filter subtracts from all negated shapes),
  so the consumer removes the moved-in value at the start.

Consistency is maintained even if the Filter passes through more changes than
strictly necessary: `Shape.convert_change/3` filters out any that do not
belong, using the correct subquery view for the change's position relative to
the splice boundary.

### Move-outs

In some scenarios the consumer processes move-outs the moment the move-out
message is received, which can be mid-transaction. This is safe:

- **Positive**: the old index already included the moved-out value, so changes
  for both before and after the move-out are captured.
- **Negated**: a move-out from the subquery view means rows that _were_
  excluded now become included — effectively a move-in from the shape's
  perspective. This case follows move-in semantics (buffering, splice
  boundary, etc.).
