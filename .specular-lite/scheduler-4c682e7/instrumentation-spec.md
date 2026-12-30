# Scheduler capture map

Category A. Each run serializes the Rust head's tonic methods. Five scenarios use direct calls and two use worker RPCs over loopback.
Each trace has a config header, timestamped events at the head and a footer
recording how many events were written. No cleanup loop runs concurrently.

| Event | Rust trigger | Model operation |
| --- | --- | --- |
| Init | After worker registration and optional actor creation | Initial state |
| Submit | submit_task or submit_actor_task returns | Submit(t) |
| InputAvailable | put_object publishes the delayed input | InputAvailable |
| Poll | poll_task with capacity 1 returns a grant or empty list | Poll(w) including Lease, or unchanged if disabled |
| Start | start_task returns its acceptance bit | AcceptStart then Start or unchanged |
| Report | complete_task or fail_task returns success or FailedPrecondition | AcceptOutput or AcceptReport then Report or unchanged |
| Lose | unregister_worker or cleanup_expired_workers completes | Lose(w) including actor recovery |

The driver takes the head state mutex after each response, before the next
request. Read queue order, worker membership, last assignment, actor owner,
task count, each task's state, holder, grant, attempt, retry budget and actor
sequence from the scheduler. Read actor status, next sequence and restart
count from the head. A failed actor has no count field. Slots are fixed at
two. Worker and task IDs map to registration and submission positions.
Output numbers use their producing task, with zero for an unrelated ID.
Absent owners and ordinary task sequence numbers use zero. Actor method
numbers start at one in the model and zero in Rust. MC audit flags and
the replay cursor are model bookkeeping only.
