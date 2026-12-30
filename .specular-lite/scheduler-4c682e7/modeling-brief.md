# Scheduler modeling brief

## Scope and history

mini-ray 4c682e7d94490e27db95dfcaf32c2e28b450c7d9, clean main at start.
Category A, distributed RPCs to one Rust head. It serializes scheduler transitions
under a state mutex. The December 24 review predates the assignment fence and
actor pin fixes in 7dfde3f, repeated starts in 4ffeff7 and the recovery tests
through PR #10. Model the current guards. The earlier issues motivate
regression checks. No new implementation defect is assumed.

## Scenarios and source map

Line numbers refer to crates/mini-ray-{scheduler,head}/src/lib.rs as S and H.

1. Competing polls and delayed RPCs. S255–334,680–740 and H430–467.
   The first eligible ready job wins, then the first eligible queued lease
   from a busiest peer with at least two leases. The peer can also hold
   running work. A new assignment invalidates earlier starts and reports
   even on the same worker. Accept repeated starts for the current grant.
2. Failure and expiry. S335–404,524–612,806–825 and H93–102,469–508.
   Validate completion including output before publishing. Failure or
   worker removal consumes one retry when available. Explore loss between
   lease and start, after acceptance without a report and after completion.
3. Actor order and recovery. H179–222,353–401 and S405–439,724–774.
   Submit in sequence. Delay the first input while later calls are ready.
   Pin at lease. Release the pin, retry tasks and decide restart or cancel
   outstanding calls in one head critical section. Allow a second owner loss.

## Assumptions and exclusions

Use unique task/output IDs, one actor, two slots per worker, initially
registered workers and no pressure or targeted placement. Model a poll for
one grant, valid through the RPC capacity field. Queues can fill through
successive polls. Dead workers do not re-register. Single-worker removal
abstracts expiry or unregister. Handler failure and loss may occur in any
order. Check request eligibility over arbitrary old and invalid tokens.
Effects of rejected RPCs and accepted repeated starts are stuttering steps.
No clock, handler side effects, client timeouts, transport delivery guarantees,
head crash, cleanup, general dependency graph, storage visibility or liveness.
No claim of exactly-once execution across heartbeat loss.

## Safety questions

Check types, exclusive queue membership and live ownership, no stealing
after start, valid starts and reports only, stable terminal state, retry
accounting, ordered actor execution, pin continuity and restart exhaustion.
Exercise each with finite configurations and test the checks by introducing
deliberate model faults. Review any baseline violation against the Rust
source and attempt reproduction before classifying it.
