# Rust trace coverage

**All six scheduler transitions matched.** Eight complete traces include 90
events, counting eight initial snapshots. Every transition compares the
post-state. There are no event-only matches or inferred silent transitions.
The traces cover selected paths through the model at mini-ray
`4c682e7`. They do not measure Rust line or interleaving coverage.

| Base transition | Events | What ran |
| --- | ---: | --- |
| Submit | 14 | Ordinary and actor submissions, including a pending method |
| InputAvailable | 1 | The Rust head stored the missing input and unblocked the method |
| Poll | 23 | 18 grants through Lease, including a steal, and five empty responses |
| Start | 19 | 17 accepted starts including a repeated start, plus two stale rejections |
| Report | 20 | Eight completions, three handler failure reports, nine rejected reports |
| Lose | 5 | One timeout and four unregisters, including two lost acknowledgements |

Lease runs inside Poll. Start and Report check the reply against the base
predicates even on rejection. The trace wrapper then checks unchanged
state. The post-state check covers every observable scheduler field in
the [capture map](../instrumentation-spec.md). Handler counts and task
output bytes are independent Rust assertions.

| Accepted trace | Events | Path exercised |
| --- | ---: | --- |
| [retry](../traces/retry.ndjson) | 15 | Reused worker, stale grant, repeated start, unstarted and wrong-output reports, terminal rejection |
| [report_boundaries](../traces/report_boundaries.ndjson) | 14 | The correct grant cannot publish to another task’s output. A second handler failure exhausts the only retry and makes object lookup fail. |
| [steal](../traces/steal.ndjson) | 12 | A queued lease moves while its running peer stays on the original worker |
| [ordering](../traces/ordering.ndjson) | 16 | A later method waits for an earlier input, ordinary work bypasses it, a different worker cannot acquire the pinned actor |
| [exhaustion](../traces/exhaustion.ndjson) | 11 | Two unregisters consume a restart and fail both actor calls despite remaining method retries |
| [expiry](../traces/expiry.ndjson) | 8 | The real heartbeat timeout removes a worker with one running and one queued task. Cleanup is invoked directly. A late report fails. |
| [lost_ack_retry](../traces/lost_ack_retry.ndjson) | 8 | After a gRPC error on an accepted start, removal allows the other worker to execute attempt 1 |
| [lost_ack_zero](../traces/lost_ack_zero.ndjson) | 6 | The same fault causes terminal failure. No worker runs the handler. |

The first six scenarios call the real Rust head methods in process.
The last two use production worker code over loopback gRPC. A test service
forwards the start to the real head, captures acceptance, then substitutes
`UNAVAILABLE` for the successful reply. This tests a known server decision
with an error at the caller. It does not emulate a TCP partition, crash or
failed unregister. Calls are serialized for capture. The model checks head
decisions and state, not the worker's local execution or wall-clock timing.

[Replay evidence](../evidence/replay.txt) includes the five negative controls
and the post-replay safety check. See [reproduction](INSTRUMENTATION.md).
