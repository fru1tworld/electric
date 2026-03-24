# Consumer Event Handling Design

## Goal

Simplify `Electric.Shapes.Consumer` by separating:

- process and lifecycle concerns
- event interpretation
- log writing
- imperative side effects

The main target is the current subquery runtime work from
`simple-subqueries-with-dnf-plan.md`, but the design should also leave the
consumer in a cleaner shape for the non-subquery path.

This document is a design for a refactor, not a description of current code.

## Current Problems

### 1. `Consumer` owns too many responsibilities

Today `lib/electric/shapes/consumer.ex` is doing all of the following:

- GenServer lifecycle and supervision behavior
- initialization of storage, snapshotter, and subscriptions
- initial snapshot buffering and transaction fragment assembly
- subquery runtime initialization
- event interpretation for complete transactions and dependency events
- log writing
- control-message writing
- flush bookkeeping
- move-in query startup
- subquery index synchronization
- client and materializer notifications

That makes the main event path hard to follow and hard to change safely.

### 2. `NoSubqueries` has the wrong abstraction boundary

`NoSubqueries` currently implements the subquery state-machine protocol, but it
is not really "a subquery thing". It is the default event behavior for a shape
that does not need the subquery runtime.

It is also overloaded with another meaning: when DNF compilation fails or the
shape is unsupported, the consumer also falls back to `NoSubqueries`, and then
special-cases dependency events to invalidate the shape. That means one module
is standing for both:

- "plain/default event handling"
- "unsupported subquery runtime"

Those are different concerns and should be represented explicitly.

### 3. `apply_subquery_event/3` is doing too many jobs

The current `apply_subquery_event/3` function in `consumer.ex`:

- calls the subquery state machine
- swaps the runtime state
- updates the subquery routing index
- executes low-level actions
- computes notification bounds
- infers flush behavior from action sequences
- handles termination side effects

This is the main source of complexity in the current design.

### 4. Low-level action tuples leak storage details into the state machine

The current actions:

- `{:store, items}`
- `{:control, message}`
- `:start_move_in_query`
- `{:flush, source_offset}`
- `{:truncate, xid}`
- `:shutdown`

push too much low-level detail into the state machine. In particular:

- `{:control, message}` exposes storage encoding concerns
- move-in splice behavior is represented as a sequence of tiny low-level steps
- `{:flush, source_offset}` is not really a write action at all

This forces the consumer and the state machine to coordinate through implicit
action ordering instead of through clearer semantic operations.

## Design Goals

### Primary goals

- `Consumer` should own process/lifecycle behavior, not semantic event logic.
- A dedicated event handler should interpret high-level events.
- Log writes and imperative side effects should be planned first, then executed.
- Unsupported subquery behavior should be explicit.
- The default path and the subquery path should share the same outer contract.

### Non-goals for the first refactor

- Do not refactor transaction fragment assembly into the new framework yet.
- Do not force all consumer logic into event handlers in one step.
- Do not introduce a deep polymorphic framework unless it materially simplifies
  implementation.

The first cut should cover the event path that currently flows through
`apply_subquery_event/3`, especially:

- complete transactions
- dependency materializer events
- move-in query callbacks
- global LSN updates

## Proposed Core Abstractions

## 1. Event handler

Replace `state.subquery_state` with `state.event_handler`.

The event handler owns semantic interpretation of high-level events and carries
the runtime state needed for that interpretation.

### Proposed module family

- `Electric.Shapes.Consumer.EventHandler`
- `Electric.Shapes.Consumer.EventHandler.Default`
- `Electric.Shapes.Consumer.EventHandler.UnsupportedSubquery`
- `Electric.Shapes.Consumer.EventHandler.Subqueries.Steady`
- `Electric.Shapes.Consumer.EventHandler.Subqueries.Buffering`

### Proposed responsibilities

`Consumer.EventHandler` should:

- build the initial handler from consumer state
- dispatch `handle_event/2`
- expose routing-relevant views for subquery index synchronization

The concrete handler modules should:

- hold runtime state
- interpret events
- return a plan for what should happen

### Proposed public contract

```elixir
defmodule Electric.Shapes.Consumer.EventHandler do
  alias Electric.Shapes.Consumer.Plan

  @type t() :: term()

  @spec build(Electric.Shapes.Consumer.State.t()) :: t()
  @spec handle_event(t(), term()) ::
          {:ok, t(), Plan.t()} | {:stop, term()}
  @spec routing_views(t()) :: %{[String.t()] => MapSet.t()}
end
```

### Why this is the right boundary

- The consumer does not need to know whether it is handling the default path or
  a subquery path.
- The consumer only needs a uniform contract: handle event, get plan, execute
  plan.
- The handler becomes the single place where move queue, buffering, and splice
  semantics live.

## 2. Plan

Use a small `Plan` struct as the output of event interpretation.

```elixir
defmodule Electric.Shapes.Consumer.Plan do
  defstruct log_ops: [], effects: [], ack_source_offset: nil
end
```

### Fields

- `log_ops`
  - semantic append operations that will write to the shape log
- `effects`
  - imperative operations that do not directly write to the log
- `ack_source_offset`
  - source offset that should be considered flushed after this event

### Why `ack_source_offset` belongs at the plan level

It should not be a log op because it is not itself a write.

It should not be buried inside an effect because it is part of the consumer's
core bookkeeping and directly affects flush behavior.

It must be able to exist even when there are no log writes. For example, a
transaction may produce no relevant changes for a shape, but its source offset
still needs to be acknowledged.

### Why a struct is useful here

- It makes the handler contract explicit.
- It keeps the executor interface stable.
- It avoids encoding meaning into positional tuples.

The `Plan` struct should stay small. It is not intended to become a generic
workflow engine.

## 3. Log operations

`log_ops` should represent semantic append operations, not low-level storage
calls.

### Proposed modules

- `Electric.Shapes.Consumer.LogOp.AppendChanges`
- `Electric.Shapes.Consumer.LogOp.AppendControl`
- `Electric.Shapes.Consumer.LogOp.AppendMoveInSnapshot`

These should be simple structs, not protocols.

### Why plain modules, not protocols

For now this is a closed internal set of operations.

The consumer does not need open-world extensibility here. The important thing
is that one executor can see and handle the full set of operations in one
place.

That has practical benefits:

- easier to grep and review
- easier to keep accumulator logic together
- easier to reason about write ordering and notification bounds

### Proposed operation shapes

```elixir
defmodule Electric.Shapes.Consumer.LogOp.AppendChanges do
  defstruct changes: [], default_xid: nil
end

defmodule Electric.Shapes.Consumer.LogOp.AppendControl do
  defstruct message: nil
end

defmodule Electric.Shapes.Consumer.LogOp.AppendMoveInSnapshot do
  defstruct rows: []
end
```

### Why `AppendMoveInSnapshot`

This is intentionally named as an append operation, not a splice operation.
The state machine decides splice ordering. The executor only performs the
append in the order the plan specifies.

`AppendMoveInSnapshot` should mean:

- append the move-in query rows
- append the trailing `snapshot-end` control message

That keeps the "write the snapshot and its trailing control message" behavior
as one semantic unit.

### Why `AppendMoveInSnapshot` is better than exposing raw control messages

The current splice logic has to emit:

- move-in control broadcast
- query rows
- snapshot-end control message

The state machine should care about the splice boundary and ordering, but it
should not have to micromanage storage-specific details like "emit this special
control record after those rows". The executor can own that lower-level
encoding rule.

## 4. Effects

`effects` should represent imperative actions that are not log writes.

### Proposed modules

- `Electric.Shapes.Consumer.Effect.StartMoveInQuery`

That may be the only effect needed in the first cut.

Possible later additions could include:

- `InvalidateShape`
- `EmitTelemetry`

but those should only be added if they make the code cleaner.

### Why plain modules, not protocols

For the same reason as log ops: this is an internal closed set right now.

If the effect set grows substantially later, switching to protocols would still
be easy. It is better to keep the initial refactor simple.

## 5. Plan executor

Add a dedicated executor module:

- `Electric.Shapes.Consumer.PlanExecutor`

This module should execute a `Plan` against consumer state and return the
updated state plus execution metadata.

### Proposed contract

```elixir
defmodule Electric.Shapes.Consumer.PlanExecutor do
  alias Electric.Shapes.Consumer.Plan

  @type execution_result() :: %{
          state: Electric.Shapes.Consumer.State.t(),
          num_changes: non_neg_integer(),
          total_size: non_neg_integer(),
          latest_written: Electric.Replication.LogOffset.t() | nil
        }

  @spec execute(
          Plan.t(),
          Electric.Shapes.Consumer.State.t(),
          keyword()
        ) :: execution_result()
end
```

### Responsibilities

The executor should:

- execute log ops in order
- update `latest_offset`
- accumulate bytes and counts
- track the latest written offset
- execute effects
- apply `ack_source_offset`

The executor should not decide what to do. It should only perform the planned
operations.

## Proposed Event Flow

The consumer event path should become:

1. receive a high-level event
2. call `EventHandler.handle_event(handler, event)`
3. if `{:stop, reason}`, stop the shape
4. otherwise swap in the new handler
5. diff `EventHandler.routing_views(old)` vs `routing_views(new)` and update the
   subquery routing index
6. execute the returned plan with `PlanExecutor`
7. notify materializer and clients if the log advanced

In pseudocode:

```elixir
defp apply_event(state, event, opts \\ []) do
  old_handler = state.event_handler

  case EventHandler.handle_event(old_handler, event) do
    {:stop, reason} ->
      stop_consumer(state, reason)

    {:ok, new_handler, plan} ->
      state = %{state | event_handler: new_handler}
      sync_subquery_index(state, old_handler, new_handler)

      result = PlanExecutor.execute(plan, state, opts)

      notification =
        if result.state.latest_offset != state.latest_offset do
          {{state.latest_offset, result.state.latest_offset}, result.state.latest_offset}
        end

      {result.state, notification, result.num_changes, result.total_size}
  end
end
```

This is intentionally close to the current `apply_subquery_event/3` shape, but
with much clearer separation of concerns.

## Proposed Handler Semantics

## 1. `EventHandler.Default`

This is the replacement for `NoSubqueries`.

### Responsibilities

- handle complete transactions for the default shape path
- resolve dependency refs lazily if needed for already-filled dependencies
- emit append operations for converted changes
- acknowledge the source offset for processed transactions
- ignore `:global_last_seen_lsn`
- reject subquery-only callback events

### Why it should be called `Default`

This module is not a degenerate subquery runtime. It is the normal event path
for shapes that do not need buffering/splicing behavior.

Naming it `Default` makes its role clearer and avoids teaching the codebase
that "everything is a subquery state machine even when it is not".

## 2. `EventHandler.UnsupportedSubquery`

This should explicitly represent shapes whose subquery runtime cannot be
supported.

### Responsibilities

- reject dependency and query callback events by stopping the shape
- handle other events conservatively, likely as no-ops or explicit stop paths

### Why this module matters

It removes the current overload where the default handler is also being used as
an invalidation sentinel.

That makes the consumer logic clearer:

- default handler means the default event path
- unsupported handler means the shape should stop if subquery runtime behavior
  is required

## 3. `EventHandler.Subqueries.Steady`

This is the steady-state subquery runtime.

### Responsibilities

- keep current subquery views
- keep the dependency-handle mapping
- track the global LSN already seen
- queue dependency move events
- decide whether a move is an outer move-in or outer move-out
- either emit broadcast appends or enter buffering state

### Output behavior

Examples:

- normal matching transaction
  - `AppendChanges`
  - `ack_source_offset`
- dependency move that becomes immediate outer move-out
  - `AppendControl`
- dependency move that requires outer move-in
  - transition to buffering
  - `StartMoveInQuery`

## 4. `EventHandler.Subqueries.Buffering`

This is the buffering runtime while a move-in query is in flight.

### Responsibilities

- hold:
  - `views_before_move`
  - `views_after_move`
  - triggering dependency index
  - move-in values
  - snapshot
  - move-in rows
  - move-in LSN
  - buffered transactions
  - queue of later dependency moves
  - splice boundary
- compute when the splice is ready
- when ready, emit the ordered append plan and return to steady state

### Splice ordering

The state machine is responsible for deciding this order:

1. append pre-boundary converted changes
2. append move-in control broadcast
3. append move-in snapshot rows and trailing `snapshot-end`
4. append post-boundary converted changes

The executor should not infer this ordering. It should simply execute the plan.

### Important naming point

The state machine performs the splice decision.

The log operation `AppendMoveInSnapshot` is not a splice operation. It is just
the semantic append unit for the move-in rows plus trailing snapshot-end
control message.

## Why `apply_subquery_event/3` feels complicated today

It is worth stating the exact reason, because this is what the refactor is
fixing.

The current design splits one conceptual decision across two levels:

- the state machine decides part of the semantic behavior
- the consumer reconstructs the rest from low-level action tuples

This is why the current implementation needs:

- `flush_actions/3`
- `maybe_start_move_in_query/2`
- logic that treats `{:flush, source_offset}` differently depending on whether
  anything was written
- logic that knows control messages affect size/count but not `latest_written`

Those are not isolated bugs. They are consequences of using an action format
that is too low-level for the boundary.

The proposed handler/plan split fixes this by making the handler return a more
complete semantic plan:

- what to append
- what side effects to run
- what source offset to acknowledge

## Initialization Design

Initialization should move from `initialize_subquery_runtime/1` to
`EventHandler.build/1`.

### Proposed behavior

`EventHandler.build/1` should:

- inspect the shape
- compile DNF if needed
- wait for dependency materializers if needed
- fetch current dependency views
- seed the subquery index if needed
- return one of:
  - `EventHandler.Default`
  - `EventHandler.Subqueries.Steady`
  - `EventHandler.UnsupportedSubquery`

### Why this is better

It keeps "what handler should this shape use?" as one explicit decision rather
than scattering it between:

- `initialize_subquery_runtime/1`
- `initialize_no_subqueries/1`
- special cases later in `handle_info`

## Subquery Index Synchronization

The consumer should still own synchronization of the reverse routing index,
because that is process-level shared state and not part of semantic event
interpretation.

However, it should not inspect handler internals directly except through:

```elixir
EventHandler.routing_views(handler)
```

### Why this is the right split

- the handler knows how to project its internal state into routing views
- the consumer owns stack-global side effects like index mutation

This keeps the boundary clean.

## Why log ops and effects are not protocols right now

Protocols are not forbidden, but they are not the best default for the first
refactor.

### Reasons

- The operation set is closed and internal.
- Log-op execution has shared accumulator state.
- The main simplification comes from moving routing logic out of `consumer.ex`,
  not from type-based polymorphism.
- A single executor is easier to review and reason about.

If the operation set grows large or needs open extension later, moving from
plain structs to protocols would still be straightforward.

## Migration Plan

Implement this incrementally.

### Step 1. Introduce the new outer contract

- add `Consumer.Plan`
- add `Consumer.EventHandler`
- add `Consumer.PlanExecutor`

Do not change behavior yet.

### Step 2. Move the default path first

- rename `NoSubqueries` to `EventHandler.Default`
- make it return `{:ok, next_handler, %Plan{...}}`
- keep behavior identical

This gives the non-subquery path the new contract first.

### Step 3. Add `UnsupportedSubquery`

- stop using the default handler as the invalidation sentinel
- initialize unsupported shapes explicitly into `UnsupportedSubquery`

### Step 4. Port steady and buffering subquery handlers

- move current `Steady` and `Buffering` into the new handler namespace
- replace low-level action tuples with `Plan` + log ops + effects
- delete `flush_actions/3`
- delete `maybe_start_move_in_query/2`

### Step 5. Collapse `apply_subquery_event/3`

Replace it with a smaller helper that:

- calls the handler
- updates routing views
- executes the plan
- computes notification bounds

### Step 6. Clean up naming in `State`

- rename `subquery_state` to `event_handler`

At that point the remaining consumer code should read much more directly.

## Explicit Decisions

These are the design choices this document recommends.

### Chosen

- Use an `EventHandler` abstraction.
- Use `{:ok, next_handler, plan}` and `{:stop, reason}` as the handler return
  contract.
- Use a `Plan` struct.
- Keep `ack_source_offset` at the plan level.
- Use semantic log operations, not raw action tuples.
- Use `AppendMoveInSnapshot` to represent "append move-in rows plus trailing
  snapshot-end control message".
- Keep log ops and effects as plain structs and plain executor modules for now.
- Add `UnsupportedSubquery` explicitly.

### Not chosen

- Do not use `{:error, reason}` for normal shape invalidation/termination.
- Do not make `ack_source_offset` a kind of effect.
- Do not attach `ack_source_offset` only to write operations.
- Do not use protocols for log ops or effects in the first cut.
- Do not refactor transaction fragment assembly into the new framework yet.

## Implementation Notes For The Agent Doing The Refactor

### Keep the first refactor narrow

Only move the complete-event path behind the new abstractions. Leave the
transaction-fragment assembly path mostly as-is until the new handler/executor
split is working.

### Preserve current ordering semantics

The move-in path is sensitive to ordering. The refactor must preserve:

1. pre-boundary changes
2. move-in control broadcast
3. move-in query rows
4. snapshot-end control
5. post-boundary changes

The design is changing the representation of that behavior, not the behavior
itself.

### Preserve current flush behavior

The current flush behavior is subtle and must not regress.

In particular:

- transactions with no written rows may still need source-offset acknowledgement
- plans with writes should map the latest written offset to the source offset
- plans without writes should still be able to call `consider_flushed/2`

### Preserve materializer/client notification semantics

Only log advancement should trigger new-change notification bounds.

Effects that do not append to the log must not accidentally produce a client
notification range.

### Keep executor logic centralized

Do not scatter append logic across multiple modules on the first pass.

It is better for `PlanExecutor` to own:

- log-op execution
- metrics/count accumulation
- `latest_written` tracking
- ack application

than to split that logic prematurely.

## Summary

The intended end state is:

- `Consumer` owns process behavior
- `EventHandler` owns event semantics
- `Plan` is the handoff object
- `PlanExecutor` owns execution
- log ops are semantic append operations
- effects are imperative non-log actions

The main simplification is not "more modules". The main simplification is that
the state machine stops emitting low-level tuples and the consumer stops
reconstructing semantics from them.
