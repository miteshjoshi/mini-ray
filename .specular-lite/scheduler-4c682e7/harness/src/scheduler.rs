//! Read-only projection for the scratch build.
use super::*;
use serde_json::{json, Value};

impl Scheduler {
    pub fn trace_snapshot(&self, workers: &[WorkerId], jobs: &[TaskId], actor: ActorId) -> Value {
        let wid = |id: &WorkerId| workers.iter().position(|w| w == id).unwrap() + 1;
        let tid = |id: &TaskId| jobs.iter().position(|t| t == id).unwrap() + 1;
        let queue = |q: &VecDeque<TaskId>| q.iter().map(tid).collect::<Vec<_>>();
        let mut live = self.workers.keys().map(wid).collect::<Vec<_>>();
        live.sort();
        let held = workers
            .iter()
            .map(|w| {
                self.workers
                    .get(w)
                    .map(|r| queue(&r.leased))
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>();
        let tasks = jobs
            .iter()
            .map(|id| {
                let record = &self.tasks[id];
                let (phase, owner) = match &record.state {
                    TaskState::Pending => ("pending", 0),
                    TaskState::Ready => ("ready", 0),
                    TaskState::Leased(w) => ("leased", wid(w)),
                    TaskState::Running(w) => ("running", wid(w)),
                    TaskState::Finished => ("done", 0),
                    TaskState::Failed(_) => ("failed", 0),
                };
                let s = &record.spec;
                if let Some(id) = s.actor_id {
                    assert_eq!(id, actor);
                }
                json!({"phase":phase, "owner":owner, "attempt":s.attempt, "grant":s.assignment_id,
                   "seq":s.actor_sequence.map(|n| n+1).unwrap_or(0), "budget":s.max_retries})
            })
            .collect::<Vec<_>>();
        json!({"submitted":self.tasks.len(), "tasks":tasks, "serial":self.last_assignment,
              "ready":queue(&self.ready), "live":live, "held":held,
              "pin":self.actor_owners.get(&actor).map(wid).unwrap_or(0)})
    }
}
