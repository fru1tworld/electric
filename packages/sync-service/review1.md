**Findings**
- High: legacy move-out handling is broken in [tag_tracker.ex:194](/Users/rob/src/electric-sql/worktrees/alt1/packages/elixir-client/lib/electric/client/tag_tracker.ex#L194). `generate_synthetic_deletes/5` now unconditionally walks `data.active_conditions`, but legacy flat-tag messages still store `active_conditions: nil`. That crashes on the first move-out instead of applying the old “remove only when no tags remain” behavior. I reproduced this with the targeted Elixir client suite: 6 product-test failures all hit this path (`receives move-out`, `multiple matching rows`, `partial move-out`, `resume preserves move-out state`, etc.).
- Medium: DNF compile failure does not have one consistent contract. The filter silently falls back in [filter.ex:91](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/filter.ex#L91), querying silently drops back to non-DNF metadata in [querying.ex:333](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/querying.ex#L333), while the consumer initializes `NoSubqueries` in [consumer.ex:1187](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/consumer.ex#L1187) and only invalidates later on the first dependency event in [consumer.ex:373](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/consumer.ex#L373). That means a shape can be accepted, snapshot successfully, and only fail under live traffic.
- Low: one new client test is broken on the current Elixir version: [client_test.exs:2834](/Users/rob/src/electric-sql/worktrees/alt1/packages/elixir-client/test/electric/client_test.exs#L2834) uses `String.count/2`, which is undefined here. That leaves the targeted client suite at 7 failures instead of 6.

**Module Design**
The direction is better than before. `DnfPlan` is a worthwhile extraction, and `Subqueries.Steady` / `Buffering` / `MoveQueue` are much clearer than the older move-handling path.

The boundaries are still not fully clean:
- `Consumer` is still doing too much. It owns GenServer lifecycle, subquery-runtime bootstrapping, reverse-index seeding/sync, action execution, and log writing; see [consumer.ex:1183](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/consumer.ex#L1183).
- `Shape` still mixes declarative shape definition with runtime projection/evaluation concerns; `convert_change/3` now needs runtime-only opts like `dnf_plan`, `extra_refs`, `stack_id`, and `shape_handle`; see [shape.ex:623](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/shape.ex#L623) and [shape.ex:720](/Users/rob/src/electric-sql/worktrees/alt1/packages/sync-service/lib/electric/shapes/shape.ex#L720).
- The two `SubqueryIndex` modules have different responsibilities but nearly identical names, which makes the interface harder to reason about.

**Improvements**
- Compile once, consume everywhere. Introduce a single compiled artifact such as `CompiledShape` or `ShapeRuntime` that owns the `DnfPlan`, capability flags, and tag/metadata helpers. `Filter`, `Querying`, and `Consumer` should consume that instead of each calling `DnfPlan.compile/1` independently.
- Extract a `Consumer.SubqueryRuntime` boundary. Let it own dependency views, buffering state, reverse-index sync, and emitted actions; let `Consumer` remain the GenServer shell plus storage writer.
- Split `Shape` into spec vs projector. Keep `Shape` as validated request/config; move `convert_change` and row-metadata projection into a dedicated projector module.
- On the client, do not encode “legacy tags” vs “DNF tags” with `active_conditions: nil`. Use separate modes or separate modules. The regression above came directly from that ambiguous interface.
- Rename the index pair to something role-based, e.g. `Filter.SubqueryMembershipIndex` and `Filter.Indexes.SubqueryWhereIndex`.

**Verification**
Targeted `sync-service` suites passed: DNF, filter, consumer, querying, router, and the new subquery integrations. Targeted `elixir-client` suites failed with 7 failures: 6 real regressions from `TagTracker`, 1 broken test helper.
