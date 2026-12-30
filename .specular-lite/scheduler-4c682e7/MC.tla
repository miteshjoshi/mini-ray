----------------------------- MODULE MC -----------------------------
EXTENDS Scheduler
CONSTANT MaxGrants
\* Event monitors are evaluated on every edge, before TLC deduplication.
VARIABLE audit
MCInit == Init /\ audit = [steal |-> TRUE, terminal |-> TRUE,
    retry |-> TRUE, restart |-> TRUE, fresh |-> TRUE]

\* An active task can lose its owner through failure, successful completion
\* or removal. Cancellation of an actor follows that retry decision.
Lost(t) == phase[t] \in Active /\ owner[t] \notin live'
RetryOK(t,failedTask) ==
    LET consumes == Lost(t) \/ t = failedTask IN
    /\ attempt'[t] = IF consumes /\ attempt[t] < RetryLimit
                     THEN attempt[t]+1 ELSE attempt[t]
    /\ consumes => phase'[t] =
         IF attempt[t] = RetryLimit \/ (t \in Calls /\ broken')
         THEN "failed" ELSE "ready"
PinLost == pin # 0 /\ pin \notin live'
RestartOK ==
    /\ restarts' = IF PinLost /\ restarts < RestartLimit
                   THEN restarts+1 ELSE restarts
    /\ broken' = (broken \/ (PinLost /\ restarts = RestartLimit))
    /\ (pin # 0 /\ ~PinLost) => pin' = pin
    /\ PinLost => pin' = 0
\* Pass the task from Report(t,FALSE), never infer failure from phase'.
\* Zero is outside J and denotes a step without a handler failure report.
Audit(failedTask) ==
    audit' = [
       steal |-> \A t \in J: (phase[t] = "running" /\ owner'[t] # 0)
                               => (owner'[t] = owner[t] /\ phase'[t] = "running"),
       terminal |-> \A t \in J: phase[t] \in EndStates => phase'[t] = phase[t],
       retry |-> \A t \in J: RetryOK(t,failedTask),
       restart |-> RestartOK,
       fresh |-> \A t \in J:
         IF owner'[t] # 0 /\ owner'[t] # owner[t]
         THEN grant'[t] = serial+1 /\ serial' = serial+1
         ELSE grant'[t] = grant[t] ]
MCNext ==
    \/ /\ (WithoutFailureReport \/ (serial < MaxGrants /\ \E w \in live: Poll(w)))
       /\ Audit(0)
    \/ \E t \in J: Report(t,FALSE) /\ Audit(t)

TypeOK ==
    /\ phase \in [J -> ({"new","pending","ready"} \cup Active \cup EndStates)]
    /\ live \subseteq W /\ owner \in [J -> W \cup {0}]
    /\ serial \in 0..MaxGrants /\ grant \in [J -> 0..serial]
    /\ attempt \in [J -> 0..RetryLimit] /\ submitted \in 0..JobCount
    /\ pin \in live \cup {0} /\ restarts \in 0..RestartLimit /\ broken \in BOOLEAN
    /\ ready \in Seq(J) /\ held \in [W -> Seq(J)]
    /\ \A t \in J: (t > submitted) = (phase[t] = "new")
QueueIntegrity ==
    /\ Len(ready) = Cardinality(Elems(ready))
    /\ \A w \in W: Len(held[w]) <= 2 /\ Len(held[w]) = Cardinality(Elems(held[w]))
    /\ \A t \in J:
        /\ (t \in Elems(ready)) = (phase[t] = "ready")
        /\ (owner[t] # 0) = (phase[t] \in Active)
        /\ owner[t] # 0 => (owner[t] \in live /\ grant[t] > 0)
        /\ \A w \in W: (t \in Elems(held[w])) = (owner[t] = w)
\* Reconstruct eligibility independently from worker queues. Test even
\* removed workers, token 0, all older grants and one unissued token.
Fencing ==
    \A t \in J, w \in W, a \in 0..(serial+1):
       LET current == w \in live /\ t \in Elems(held[w]) /\ a = grant[t]
           running == current /\ phase[t] = "running"
       IN /\ AcceptStart(t,w,a) = current
          /\ AcceptReport(t,w,a) = running
          \* Zero is unrelated. Each positive ID belongs to exactly one task.
          /\ \A out \in 0..JobCount:
                AcceptOutput(t,w,a,out) = (running /\ out = t)
ActorOrder ==
    \A t \in Calls: phase[t] \in Active =>
        /\ pin = owner[t]
        /\ \A u \in Calls: u < t => phase[u] \in EndStates
ActorExhaustion ==
    broken => (pin = 0 /\ restarts = RestartLimit /\
        \A t \in Calls: t <= submitted => phase[t] \in EndStates)
QueuedStealsOnly == audit.steal
TerminalStable == audit.terminal
RetryAccounting == audit.retry
RestartAccounting == audit.restart
FreshAssignments == audit.fresh
=====================================================================
