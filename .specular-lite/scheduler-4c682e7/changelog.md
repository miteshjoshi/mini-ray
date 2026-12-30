# Implementation trace validation

## 2026-12-30

- Round one matched the five direct head scenarios. The replay script
  initially expected a different diagnostic for the intentionally corrupted
  start. It now checks for TLC's named TraceMatched violation and the event
  cursor. No model property or state comparison changed.
- Round two added two live worker gRPC scenarios. All seven traces matched.
  The five common traces were identical apart from timestamps. All three
  deliberately corrupted traces were rejected at the intended event.
- After replay, MC.cfg completed with all ten invariants enabled. It uses
  three workers, two actor methods followed by an ordinary task, six grants,
  one retry and one restart. At that point Scheduler.tla and MC.tla were unchanged
  from commit 619154a. No runtime defect was reproduced.

## PR 11 review

- Added two controls that passed incorrectly under the old checker. Fencing
  now checks every output ID. RetryAccounting receives the task ID from the
  failure report, independent of the task's resulting phase.
- All nine searches retained their state counts. All twelve injected faults
  were detected. The new Rust report_boundaries trace also caught both faulty
  models. Eight fresh traces matched all 90 events, five altered traces were
  rejected, and the separate MC.cfg check passed.
