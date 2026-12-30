//! Serialized RPC scenarios. Capture each decision before the next request.
use super::*;
use serde_json::{json, Value};
use std::fs::File;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

fn timestamp() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        .to_string()
}

struct Run {
    head: HeadService,
    workers: Vec<WorkerId>,
    jobs: Vec<TaskId>,
    outputs: Vec<ObjectId>,
    actor: ActorId,
    input: ObjectId,
    file: File,
    count: usize,
    retries: u32,
    calls: usize,
    delayed: bool,
}

impl Run {
    async fn new(
        name: &str,
        workers: usize,
        jobs: usize,
        calls: usize,
        retries: u32,
        restarts: u32,
        delayed: bool,
    ) -> Self {
        Self::configured(
            name,
            (0..workers).map(|_| WorkerId::new()).collect(),
            jobs,
            calls,
            retries,
            restarts,
            delayed,
        )
        .await
    }
    async fn configured(
        name: &str,
        worker_ids: Vec<WorkerId>,
        jobs: usize,
        calls: usize,
        retries: u32,
        restarts: u32,
        delayed: bool,
    ) -> Self {
        let workers = worker_ids.len();
        let path = std::path::PathBuf::from(std::env::var_os("MINI_RAY_TRACE_DIR").unwrap())
            .join(format!("{name}.ndjson"));
        let mut file = File::create(path).unwrap();
        writeln!(
            file,
            "{}",
            json!({"tag":"config","ts":timestamp(),"workers":workers,"jobs":jobs,
           "calls":calls,"retries":retries,"restarts":restarts,"delayed":delayed})
        )
        .unwrap();
        let mut r = Self {
            head: HeadService::with_defaults(),
            workers: worker_ids,
            jobs: vec![],
            outputs: vec![],
            actor: ActorId::new(),
            input: ObjectId::new(),
            file,
            count: 0,
            retries,
            calls,
            delayed,
        };
        for id in &r.workers {
            r.head
                .register_worker(Request::new(RegisterWorkerRequest {
                    worker_id: id.to_string(),
                    slots: 2,
                }))
                .await
                .unwrap();
        }
        if calls > 0 {
            r.head
                .create_actor(Request::new(CreateActorRequest {
                    actor_id: r.actor.to_string(),
                    actor_type: "Counter".into(),
                    max_restarts: restarts,
                    ..Default::default()
                }))
                .await
                .unwrap();
        }
        r.emit("Init", json!({})).await;
        r
    }

    async fn emit(&mut self, name: &str, msg: Value) {
        let state = self.head.state.lock().await;
        let mut view = state
            .scheduler
            .trace_snapshot(&self.workers, &self.jobs, self.actor);
        if let Some(actor) = state.actors.get(&self.actor) {
            view["nextCall"] = json!(actor.next_actor_sequence);
            view["broken"] = json!(matches!(actor.state, ActorState::Failed(_)));
            if let ActorState::Alive { restarts } = actor.state {
                view["restarts"] = json!(restarts);
            }
        }
        self.count += 1;
        writeln!(
            self.file,
            "{}",
            json!({"tag":"trace","ts":timestamp(),
            "event":{"name":name,"nid":"head","msg":msg,"state":view}})
        )
        .unwrap();
    }

    fn finish(mut self) {
        writeln!(
            self.file,
            "{}",
            json!({"tag":"end","ts":timestamp(),"events":self.count})
        )
        .unwrap();
        self.file.flush().unwrap();
    }

    async fn submit(&mut self) {
        let t = self.jobs.len() + 1;
        let out = ObjectId::new();
        let deps = if self.delayed && t == 1 {
            vec![self.input.to_string()]
        } else {
            vec![]
        };
        let task = if t <= self.calls {
            self.head
                .submit_actor_task(Request::new(SubmitActorTaskRequest {
                    actor_id: self.actor.to_string(),
                    method_id: "add".into(),
                    dependencies: deps,
                    output_id: out.to_string(),
                    max_retries: self.retries,
                }))
                .await
                .unwrap()
                .into_inner()
                .task_id
        } else {
            self.head
                .submit_task(Request::new(SubmitTaskRequest {
                    function_id: "work".into(),
                    dependencies: deps,
                    output_id: out.to_string(),
                    max_retries: self.retries,
                }))
                .await
                .unwrap()
                .into_inner()
                .task_id
        };
        self.jobs.push(TaskId::from_string(&task).unwrap());
        self.outputs.push(out);
        self.emit("Submit", json!({"t":t})).await;
    }

    async fn input(&mut self) {
        self.head
            .put_object(Request::new(PutObjectRequest {
                object_id: self.input.to_string(),
                data: vec![1],
            }))
            .await
            .unwrap();
        self.emit("InputAvailable", json!({})).await;
    }

    fn worker(&self, w: usize) -> String {
        self.workers[w - 1].to_string()
    }
    fn task(&self, lease: &TaskLease) -> usize {
        self.jobs
            .iter()
            .position(|id| id.to_string() == lease.task_id)
            .unwrap()
            + 1
    }

    async fn poll(&mut self, w: usize) -> Option<TaskLease> {
        let mut tasks = self
            .head
            .poll_task(Request::new(PollTaskRequest {
                worker_id: self.worker(w),
                capacity: 1,
            }))
            .await
            .unwrap()
            .into_inner()
            .tasks;
        assert!(tasks.len() <= 1);
        let lease = tasks.pop();
        self.record_poll(w, lease.as_ref()).await;
        lease
    }

    async fn record_poll(&mut self, w: usize, lease: Option<&TaskLease>) {
        let msg = if let Some(l) = lease {
            let t = self.task(l);
            assert_eq!(self.outputs[t - 1].to_string(), l.output_id);
            json!({"w":w,"t":t,"a":l.assignment_id,"attempt":l.attempt,
                   "seq":l.actor_sequence.map(|n|n+1).unwrap_or(0)})
        } else {
            json!({"w":w,"t":0})
        };
        self.emit("Poll", msg).await;
    }

    async fn start(&mut self, w: usize, l: &TaskLease) -> bool {
        let accepted = self
            .head
            .start_task(Request::new(StartTaskRequest {
                worker_id: self.worker(w),
                task_id: l.task_id.clone(),
                assignment_id: l.assignment_id,
            }))
            .await
            .unwrap()
            .into_inner()
            .accepted;
        self.emit(
            "Start",
            json!({"w":w,"t":self.task(l),"a":l.assignment_id,"accepted":accepted}),
        )
        .await;
        accepted
    }

    fn output(&self, id: &str) -> usize {
        self.outputs
            .iter()
            .position(|o| o.to_string() == id)
            .map(|i| i + 1)
            .unwrap_or(0)
    }

    async fn report(&mut self, w: usize, l: &TaskLease, success: bool) -> bool {
        let result = if success {
            self.head
                .complete_task(Request::new(CompleteTaskRequest {
                    worker_id: self.worker(w),
                    task_id: l.task_id.clone(),
                    assignment_id: l.assignment_id,
                    output_id: l.output_id.clone(),
                    data: vec![7],
                }))
                .await
                .map(|_| ())
        } else {
            self.head
                .fail_task(Request::new(FailTaskRequest {
                    worker_id: self.worker(w),
                    task_id: l.task_id.clone(),
                    assignment_id: l.assignment_id,
                    error: "handler failure".into(),
                }))
                .await
                .map(|_| ())
        };
        if let Err(e) = &result {
            assert_eq!(e.code(), tonic::Code::FailedPrecondition);
        }
        let output = self.output(&l.output_id);
        self.emit(
            "Report",
            json!({"w":w,"t":self.task(l),"a":l.assignment_id,"success":success,
            "output":output,"accepted":result.is_ok()}),
        )
        .await;
        result.is_ok()
    }

    async fn unregister(&mut self, w: usize) {
        self.head
            .unregister_worker(Request::new(UnregisterWorkerRequest {
                worker_id: self.worker(w),
            }))
            .await
            .unwrap();
        self.emit("Lose", json!({"w":w,"cause":"unregister"})).await;
    }
}

#[tokio::test]
async fn retry() {
    let mut r = Run::new("retry", 1, 1, 0, 1, 0, false).await;
    r.submit().await;
    let first = r.poll(1).await.unwrap();
    assert!(!r.report(1, &first, true).await);
    assert!(r.start(1, &first).await);
    assert!(r.start(1, &first).await);
    assert!(r.report(1, &first, false).await);
    let retry = r.poll(1).await.unwrap();
    assert!(!r.start(1, &first).await);
    assert!(r.start(1, &retry).await);
    assert!(!r.report(1, &first, true).await);
    assert!(!r.report(1, &first, false).await);
    let mut wrong = retry.clone();
    wrong.output_id = ObjectId::new().to_string();
    assert!(!r.report(1, &wrong, true).await);
    assert!(r.report(1, &retry, true).await);
    assert!(!r.report(1, &retry, false).await);
    r.finish();
}

#[tokio::test]
async fn report_boundaries() {
    let mut r = Run::new("report_boundaries", 1, 2, 0, 1, 0, false).await;
    r.submit().await;
    r.submit().await;
    let first = r.poll(1).await.unwrap();
    let other = r.poll(1).await.unwrap();
    assert!(r.start(1, &first).await);

    // Keep the right grant but name another submitted task's real output.
    let mut wrong = first.clone();
    wrong.output_id = other.output_id.clone();
    assert!(!r.report(1, &wrong, true).await);
    assert!(r.start(1, &other).await);
    assert!(r.report(1, &other, true).await);

    // The second accepted failure must leave no result and no retry.
    assert!(r.report(1, &first, false).await);
    let retry = r.poll(1).await.unwrap();
    assert_eq!(retry.task_id, first.task_id);
    assert_eq!(retry.attempt, 1);
    assert!(r.start(1, &retry).await);
    assert!(r.report(1, &retry, false).await);
    assert!(r.poll(1).await.is_none());
    let failure = r
        .head
        .get_object(Request::new(GetObjectRequest {
            object_id: first.output_id,
        }))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), tonic::Code::FailedPrecondition);
    assert!(failure.message().contains("handler failure"));
    r.finish();
}

#[tokio::test]
async fn steal() {
    let mut r = Run::new("steal", 2, 2, 0, 1, 0, false).await;
    r.submit().await;
    r.submit().await;
    let running = r.poll(1).await.unwrap();
    let old = r.poll(1).await.unwrap();
    assert!(r.start(1, &running).await);
    let new = r.poll(2).await.unwrap();
    assert!(!r.start(1, &old).await);
    assert!(r.start(2, &new).await);
    assert!(!r.report(1, &old, true).await);
    assert!(r.report(2, &new, true).await);
    assert!(r.report(1, &running, true).await);
    r.finish();
}

#[tokio::test]
async fn ordering() {
    let mut r = Run::new("ordering", 3, 3, 2, 1, 1, true).await;
    for _ in 0..3 {
        r.submit().await;
    }
    let other = r.poll(2).await.unwrap();
    assert!(r.poll(1).await.is_none());
    r.input().await;
    let first = r.poll(1).await.unwrap();
    assert!(r.start(1, &first).await);
    assert!(r.start(2, &other).await);
    assert!(r.report(2, &other, true).await);
    assert!(r.report(1, &first, true).await);
    assert!(r.poll(2).await.is_none());
    let second = r.poll(1).await.unwrap();
    assert!(r.start(1, &second).await);
    assert!(r.report(1, &second, true).await);
    r.finish();
}

#[tokio::test]
async fn exhaustion() {
    let mut r = Run::new("exhaustion", 3, 2, 2, 2, 1, false).await;
    r.submit().await;
    r.submit().await;
    let first = r.poll(1).await.unwrap();
    assert!(r.start(1, &first).await);
    r.unregister(1).await;
    let second = r.poll(2).await.unwrap();
    assert!(r.start(2, &second).await);
    assert!(!r.report(1, &first, true).await);
    r.unregister(2).await;
    assert!(r.poll(3).await.is_none());
    r.finish();
}

#[tokio::test]
async fn expiry() {
    let mut r = Run::new("expiry", 1, 2, 0, 0, 0, false).await;
    r.submit().await;
    r.submit().await;
    let first = r.poll(1).await.unwrap();
    let _queued = r.poll(1).await.unwrap();
    assert!(r.start(1, &first).await);
    // Use the real default timeout. Never edit a heartbeat or a task record.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let expired = r.head.cleanup_expired_workers().await;
            if !expired.is_empty() {
                assert_eq!(expired[0].worker_id, r.workers[0]);
                r.emit("Lose", json!({"w":1,"cause":"expiry"})).await;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert!(!r.report(1, &first, true).await);
    r.finish();
}

#[path = "wire.rs"]
mod wire;
