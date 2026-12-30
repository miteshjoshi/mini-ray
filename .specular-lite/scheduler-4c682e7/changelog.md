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
  one retry and one restart. The base Scheduler.tla and MC.tla are unchanged
  from commit 619154a. No runtime defect was reproduced.
