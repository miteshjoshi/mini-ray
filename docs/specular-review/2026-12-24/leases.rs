use mini_ray_core::{ActorId, ObjectId, TaskSpec, WorkerId};
use mini_ray_head::HeadService;
use mini_ray_proto::miniray::v1::{head_server::Head, *};
use mini_ray_scheduler::{Scheduler, TaskState};
use tonic::Request;

fn task(deps: Vec<ObjectId>) -> TaskSpec {
    TaskSpec::new("f", deps, ObjectId::new())
}

#[test]
fn failed_input_blocks_consumer() {
    let mut s = Scheduler::default();
    let w = WorkerId::new();
    s.register_worker(w, 1);
    let mut p = task(vec![]);
    p.max_retries = 0;
    let c = task(vec![p.output_id]);
    s.submit(p.clone()).unwrap();
    s.submit(c.clone()).unwrap();
    s.lease_tasks(w, 1).unwrap();
    s.fail(w, p.task_id, "done".into()).unwrap();
    assert!(s.output_failure(p.output_id).is_some());
    assert_eq!(s.task_state(c.task_id), Some(TaskState::Pending));
    assert!(s.output_failure(c.output_id).is_none());
    assert!(s.lease_tasks(w, 1).unwrap().is_empty());
    println!("Terminal producer failed, consumer pending with no reported failure");
}

#[test]
fn over_capacity() {
    let mut s = Scheduler::default();
    let w = WorkerId::new();
    s.register_worker(w, 1);
    for _ in 0..2 {
        s.submit(task(vec![])).unwrap();
    }
    assert_eq!(s.lease_tasks(w, 2).unwrap().len(), 2);
    println!("One slot, request capacity two, granted two");
}

async fn setup() -> (HeadService, String) {
    let h = HeadService::with_defaults();
    let w = WorkerId::new().to_string();
    h.register_worker(Request::new(RegisterWorkerRequest {
        worker_id: w.clone(),
        slots: 1,
    }))
    .await
    .unwrap();
    (h, w)
}

async fn poll(h: &HeadService, w: &str) -> TaskLease {
    h.poll_task(Request::new(PollTaskRequest {
        worker_id: w.into(),
        capacity: 1,
    }))
    .await
    .unwrap()
    .into_inner()
    .tasks
    .pop()
    .unwrap()
}

async fn complete(h: &HeadService, w: &str, t: &TaskLease, data: u8) -> Result<(), tonic::Status> {
    h.complete_task(Request::new(CompleteTaskRequest {
        worker_id: w.into(),
        task_id: t.task_id.clone(),
        output_id: t.output_id.clone(),
        data: vec![data],
    }))
    .await
    .map(|_| ())
}

async fn submit(h: &HeadService) {
    h.submit_task(Request::new(SubmitTaskRequest {
        function_id: "f".into(),
        output_id: ObjectId::new().to_string(),
        max_retries: 1,
        ..Default::default()
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn earlier_report_after_reassignment() {
    let (h, w) = setup().await;
    submit(&h).await;
    let old = poll(&h, &w).await;
    h.fail_task(Request::new(FailTaskRequest {
        worker_id: w.clone(),
        task_id: old.task_id.clone(),
        error: "retry".into(),
    }))
    .await
    .unwrap();
    let new = poll(&h, &w).await;
    assert_eq!((old.attempt, new.attempt), (0, 1));
    assert_eq!(old.task_id, new.task_id);
    complete(&h, &w, &old, 7).await.unwrap();
    assert!(complete(&h, &w, &new, 9).await.is_err());
    assert_eq!(
        h.get_object(Request::new(GetObjectRequest {
            object_id: new.output_id
        }))
        .await
        .unwrap()
        .into_inner()
        .data,
        [7]
    );
    println!(
        "Synthetic conflicting RPCs on same worker ID: earlier result accepted, new one rejected"
    );
}

#[tokio::test]
async fn active_method_loses_constructor() {
    let (h, w) = setup().await;
    submit(&h).await;
    let p = poll(&h, &w).await;
    complete(&h, &w, &p, 4).await.unwrap();
    let id = ActorId::new().to_string();
    h.create_actor(Request::new(CreateActorRequest {
        actor_id: id.clone(),
        actor_type: "Counter".into(),
        constructor_dependencies: vec![p.output_id.clone()],
        max_restarts: 1,
    }))
    .await
    .unwrap();
    let call = || {
        Request::new(SubmitActorTaskRequest {
            actor_id: id.clone(),
            method_id: "get".into(),
            output_id: ObjectId::new().to_string(),
            ..Default::default()
        })
    };
    h.submit_actor_task(call()).await.unwrap();
    let first = poll(&h, &w).await;
    assert_eq!(h.cleanup_terminal_metadata(0).await.objects_removed, 0);
    complete(&h, &w, &first, 5).await.unwrap();
    h.submit_actor_task(call()).await.unwrap();
    let second = poll(&h, &w).await;
    assert_eq!(second.constructor_dependencies, vec![p.output_id.clone()]);
    h.cleanup_terminal_metadata(0).await;
    let err = h
        .get_object(Request::new(GetObjectRequest {
            object_id: p.output_id,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    println!("Constructor survived cleanup during first lease and disappeared during second lease");
}
