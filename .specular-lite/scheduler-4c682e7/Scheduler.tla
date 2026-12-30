-------------------------- MODULE Scheduler --------------------------
EXTENDS Naturals, Sequences, FiniteSets
\* S = mini-ray-scheduler/src/lib.rs, H = mini-ray-head/src/lib.rs
\* H93-100,361-399,437-449,478-490: one scheduler lock per transition.
CONSTANTS WorkerCount, JobCount, CallCount, RetryLimit, RestartLimit, DelayFirst
W == 1..WorkerCount
J == 1..JobCount
Calls == 1..CallCount
EndStates == {"done", "failed"}
Active == {"leased", "running"}
VARIABLES phase, ready, held, owner, grant, serial, attempt, live, pin,
          restarts, broken, submitted
vars == <<phase, ready, held, owner, grant, serial, attempt, live, pin,
          restarts, broken, submitted>>

Elems(q) == {q[i] : i \in DOMAIN q}
Remove(q,t) == SelectSeq(q, LAMBDA x: x # t)
First(q,P(_)) == LET ok == SelectSeq(q,P)
                 IN IF Len(ok) = 0 THEN 0 ELSE Head(ok)
Init ==
    /\ phase = [t \in J |-> "new"]
    /\ ready = <<>> /\ held = [w \in W |-> <<>>]
    /\ owner = [t \in J |-> 0] /\ grant = [t \in J |-> 0]
    /\ serial = 0 /\ attempt = [t \in J |-> 0]
    /\ live = W /\ pin = 0 /\ restarts = 0 /\ broken = FALSE /\ submitted = 0

\* H353-400 and S186-225. Calls are numbered in submission order.
\* A failed actor rejects new calls without inserting a record.
Submit(t) ==
    /\ t = submitted + 1 /\ (t \notin Calls \/ ~broken)
    /\ submitted' = t
    /\ LET wait == DelayFirst /\ t = 1 IN
        /\ phase' = [phase EXCEPT ![t] = IF wait THEN "pending" ELSE "ready"]
        /\ ready' = IF wait THEN ready ELSE Append(ready,t)
    /\ UNCHANGED <<held,owner,grant,serial,attempt,live,pin,restarts,broken>>

\* S227-253: one external dependency can unblock the first job.
InputAvailable ==
    /\ phase[1] = "pending"
    /\ phase' = [phase EXCEPT ![1] = "ready"]
    /\ ready' = Append(ready,1)
    /\ UNCHANGED <<held,owner,grant,serial,attempt,live,pin,restarts,broken,submitted>>

\* S715-774: actor ownership persists between calls. Pending earlier
\* calls count even when they are absent from the ready queue.
CanRun(t,w) ==
    \/ t \notin Calls
    \/ /\ pin \in {0,w}
       /\ \A u \in Calls \ {t}: phase[u] \notin Active
       /\ \A u \in Calls: u < t => phase[u] \in EndStates
Local(w) == First(ready,LAMBDA t: CanRun(t,w))
Victims(w) == {v \in live \ {w}: Len(held[v]) > 1}
Busiest(w) == {v \in Victims(w): \A u \in Victims(w): Len(held[v]) >= Len(held[u])}
\* S680-713: only try a busiest victim. Ties follow arbitrary map order.
Stolen(w,v) == First(held[v],LAMBDA t: phase[t] = "leased" /\ CanRun(t,w))

\* S255-303. One-grant polls. v=0 denotes a grant from the ready queue.
Lease(w,v,t) ==
    /\ t # 0
    /\ phase' = [phase EXCEPT ![t] = "leased"]
    /\ ready' = IF v = 0 THEN Remove(ready,t) ELSE ready
    /\ held' = [u \in W |-> IF u = w THEN Append(held[u],t)
                ELSE IF u = v THEN Remove(held[u],t) ELSE held[u]]
    /\ owner' = [owner EXCEPT ![t] = w]
    /\ pin' = IF t \in Calls /\ pin = 0 THEN w ELSE pin
    /\ serial' = serial + 1
    /\ grant' = [grant EXCEPT ![t] = serial + 1]
    /\ UNCHANGED <<attempt,live,restarts,broken,submitted>>
Poll(w) ==
    /\ w \in live /\ Len(held[w]) < 2
    /\ IF Local(w) # 0 THEN Lease(w,0,Local(w))
       ELSE \E v \in Busiest(w): Lease(w,v,Stolen(w,v))

\* S304-333,353-372,806-824. The guard predicates also cover old requests.
AcceptStart(t,w,a) ==
    grant[t] = a /\ owner[t] = w /\ phase[t] \in {"leased","running"}
AcceptReport(t,w,a) ==
    phase[t] = "running" /\ owner[t] = w /\ grant[t] = a
AcceptOutput(t,w,a,out) == AcceptReport(t,w,a) /\ out = t
Start(t) ==
    /\ AcceptStart(t,owner[t],grant[t])
    /\ phase' = [phase EXCEPT ![t] = "running"]
    /\ UNCHANGED <<ready,held,owner,grant,serial,attempt,live,pin,restarts,broken,submitted>>

\* H469-508, S335-404. Output IDs abstract to their unique task numbers.
\* The publishing critical section is indivisible to competing reports.
Report(t,ok) ==
    /\ IF ok THEN AcceptOutput(t,owner[t],grant[t],t)
       ELSE AcceptReport(t,owner[t],grant[t])
    /\ LET retry == ~ok /\ attempt[t] < RetryLimit IN
        /\ phase' = [phase EXCEPT ![t] =
                      IF ok THEN "done" ELSE IF retry THEN "ready" ELSE "failed"]
        /\ attempt' = [attempt EXCEPT ![t] = IF retry THEN @ + 1 ELSE @]
        /\ ready' = IF retry THEN Append(ready,t) ELSE ready
    /\ held' = [held EXCEPT ![owner[t]] = Remove(@,t)]
    /\ owner' = [owner EXCEPT ![t] = 0]
    /\ UNCHANGED <<grant,serial,live,pin,restarts,broken,submitted>>

\* S524-612 then H179-222 and S405-439 under H93-100 or H137-144.
\* Release leases in queue order. Actor cancellation follows task retries.
Lose(w) ==
    /\ w \in live
    /\ LET lost == Elems(held[w])
           retry(t) == attempt[t] < RetryLimit
           exhaust == pin = w /\ restarts >= RestartLimit
           cancel(t) == exhaust /\ t \in Calls /\ t <= submitted
                        /\ phase[t] \notin EndStates
           again == SelectSeq(held[w],retry)
       IN /\ phase' = [t \in J |->
                 IF cancel(t) THEN "failed"
                 ELSE IF t \in lost THEN IF retry(t) THEN "ready" ELSE "failed"
                 ELSE phase[t]]
          /\ ready' = SelectSeq(ready \o again,LAMBDA t: ~cancel(t))
          /\ attempt' = [t \in J |-> IF t \in lost /\ retry(t)
                                      THEN attempt[t]+1 ELSE attempt[t]]
          /\ broken' = (broken \/ exhaust)
          /\ restarts' = IF pin = w /\ ~exhaust THEN restarts+1 ELSE restarts
    /\ owner' = [t \in J |-> IF owner[t] = w THEN 0 ELSE owner[t]]
    /\ held' = [held EXCEPT ![w] = <<>>]
    /\ live' = live \ {w}
    /\ pin' = IF pin = w THEN 0 ELSE pin
    /\ UNCHANGED <<grant,serial,submitted>>

\* Separate failed reports so the checker can observe the request directly.
WithoutFailureReport ==
    \/ \E t \in J: Submit(t) \/ Start(t) \/ Report(t,TRUE)
    \/ InputAvailable
    \/ \E w \in live: Lose(w)
Next ==
    \/ WithoutFailureReport
    \/ \E t \in J: Report(t,FALSE)
    \/ \E w \in live: Poll(w)
Spec == Init /\ [][Next]_vars
=====================================================================
