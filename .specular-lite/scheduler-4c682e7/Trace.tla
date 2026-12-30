---------------------------- MODULE Trace ----------------------------
EXTENDS Scheduler, Json, IOUtils, TLC

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "traces/retry.ndjson"
Rows == TLCEval(ndJsonDeserialize(JsonFile))
Header == Rows[1]
Footer == Rows[Len(Rows)]
TraceLog == TLCEval(SubSeq(Rows,2,Len(Rows)-1))
TraceWorkers == Header.workers
TraceJobs == Header.jobs
TraceCalls == Header.calls
TraceRetries == Header.retries
TraceRestarts == Header.restarts
TraceDelay == Header.delayed

ASSUME /\ Header.tag = "config" /\ Footer.tag = "end"
       /\ Len(TraceLog) > 1 /\ Footer.events = Len(TraceLog)
       /\ TraceLog[1].event.name = "Init"
       /\ \A i \in DOMAIN TraceLog: TraceLog[i].tag = "trace" /\ TraceLog[i].event.nid = "head"

VARIABLE l
TraceInit == Init /\ l = 1
SeqNumber(t) == IF t \in Calls THEN t ELSE 0

\* Only submitted tasks have Rust records. ActorState::Failed replaces
\* Alive { restarts }, so no numeric count is available after that change.
ValidatePostState(s) ==
    /\ s.submitted = submitted' /\ Len(s.tasks) = submitted'
    /\ s.serial = serial' /\ s.pin = pin' /\ s.ready = ready'
    /\ Elems(s.live) = live' /\ Len(s.live) = Cardinality(live')
    /\ Len(s.held) = WorkerCount /\ \A w \in W: s.held[w] = held'[w]
    /\ \A t \in 1..submitted':
        LET r == s.tasks[t] IN
          /\ r.phase = phase'[t] /\ r.owner = owner'[t]
          /\ r.attempt = attempt'[t] /\ r.grant = grant'[t]
          /\ r.seq = SeqNumber(t) /\ r.budget = RetryLimit
    /\ CallCount > 0 =>
        /\ s.nextCall = Cardinality(Calls \cap (1..submitted'))
        /\ s.broken = broken'
        /\ ~broken' => s.restarts = restarts'

\* Poll is the same base action used by MC. Match the returned lease
\* separately, including the wire assignment, attempt and sequence.
TracePoll(m) ==
    /\ m.w \in live
    /\ IF m.t = 0
       THEN /\ ~ENABLED Poll(m.w)
            /\ UNCHANGED vars
       ELSE /\ m.t \in J
            /\ Poll(m.w)
            /\ owner'[m.t] = m.w /\ grant'[m.t] = serial'
            /\ m.a = serial' /\ m.attempt = attempt'[m.t]
            /\ m.seq = SeqNumber(m.t)

TraceStart(m) ==
    /\ m.w \in W /\ m.t \in J
    /\ m.accepted = AcceptStart(m.t,m.w,m.a)
    /\ IF m.accepted THEN Start(m.t) ELSE UNCHANGED vars

TraceReport(m) ==
    /\ m.w \in W /\ m.t \in J
    /\ m.accepted = (IF m.success THEN AcceptOutput(m.t,m.w,m.a,m.output)
                     ELSE AcceptReport(m.t,m.w,m.a))
    /\ IF m.accepted THEN Report(m.t,m.success) ELSE UNCHANGED vars

TraceStep(e) ==
    CASE e.name = "Init"           -> l = 1 /\ UNCHANGED vars
      [] e.name = "Submit"         -> e.msg.t \in J /\ Submit(e.msg.t)
      [] e.name = "InputAvailable" -> InputAvailable
      [] e.name = "Poll"           -> TracePoll(e.msg)
      [] e.name = "Start"          -> TraceStart(e.msg)
      [] e.name = "Report"         -> TraceReport(e.msg)
      [] e.name = "Lose"           -> Lose(e.msg.w)
      [] OTHER                     -> FALSE

TraceNext ==
    /\ l <= Len(TraceLog)
    /\ TraceStep(TraceLog[l].event)
    /\ ValidatePostState(TraceLog[l].event.state)
    /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_<<vars,l>> /\ WF_<<vars,l>>(TraceNext)
TraceMatched == <>(l > Len(TraceLog))
=====================================================================
