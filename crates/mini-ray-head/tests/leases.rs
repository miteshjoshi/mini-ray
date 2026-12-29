use mini_ray_core::{ActorId, ObjectId, TaskSpec, WorkerId};
use mini_ray_head::HeadService;
use mini_ray_proto::miniray::v1::{head_server::Head, *};
use mini_ray_scheduler::{Scheduler, TaskState};
use tonic::Request;

fn task(deps: Vec<ObjectId>) -> TaskSpec {
    TaskSpec::new("f", deps, ObjectId::new())
}

#[test]
fn terminal_failure_reaches_pending_and_late_consumers() {
    let mut s = Scheduler::default();
    let w = WorkerId::new();
    s.register_worker(w, 1);
    let mut p = task(vec![]);
    p.max_retries = 1;
    let c = task(vec![p.output_id]);
    s.submit(p.clone()).unwrap();
    s.submit(c.clone()).unwrap();
    let downstream = task(vec![c.output_id]);
    s.submit(downstream.clone()).unwrap();
    let lease = s.lease_tasks(w, 1).unwrap().pop().unwrap();
    s.mark_running(w, p.task_id, lease.assignment_id).unwrap();
    s.fail(w, p.task_id, lease.assignment_id, "done".into())
        .unwrap();
    assert_eq!(s.task_state(c.task_id), Some(TaskState::Pending));
    let retry = s.lease_tasks(w, 1).unwrap().pop().unwrap();
    s.mark_running(w, p.task_id, retry.assignment_id).unwrap();
    s.fail(w, p.task_id, retry.assignment_id, "done".into())
        .unwrap();
    let late = task(vec![p.output_id]);
    s.submit(late.clone()).unwrap();
    for spec in [&p, &c, &downstream, &late] {
        assert!(s.output_failure(spec.output_id).is_some());
    }
    assert_eq!(s.object_record(p.output_id).unwrap().ref_count, 0);
    assert_eq!(s.object_record(c.output_id).unwrap().ref_count, 0);
    assert!(s.lease_tasks(w, 1).unwrap().is_empty());
    s.object_available(p.output_id);
    let fresh = task(vec![p.output_id]);
    s.submit(fresh.clone()).unwrap();
    assert_eq!(s.task_state(fresh.task_id), Some(TaskState::Ready));
}

#[test]
fn poll_capacity_cannot_override_registered_slots() {
    let mut s = Scheduler::default();
    let w = WorkerId::new();
    s.register_worker(w, 1);
    for _ in 0..2 {
        s.submit(task(vec![])).unwrap();
    }
    assert!(s.lease_tasks(w, 0).unwrap().is_empty());
    assert_eq!(s.lease_tasks(w, 2).unwrap().len(), 1);
    assert!(s.lease_tasks(w, 2).unwrap().is_empty());
    s.register_worker(w, 1);
    assert!(s.lease_tasks(w, 2).unwrap().is_empty());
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
    let lease = h
        .poll_task(Request::new(PollTaskRequest {
            worker_id: w.into(),
            capacity: 1,
        }))
        .await
        .unwrap()
        .into_inner()
        .tasks
        .pop()
        .unwrap();
    assert!(start(h, w, &lease).await);
    lease
}

async fn start(h: &HeadService, w: &str, t: &TaskLease) -> bool {
    h.start_task(Request::new(StartTaskRequest {
        worker_id: w.into(),
        task_id: t.task_id.clone(),
        assignment_id: t.assignment_id,
    }))
    .await
    .unwrap()
    .into_inner()
    .accepted
}

async fn complete(h: &HeadService, w: &str, t: &TaskLease, data: u8) -> Result<(), tonic::Status> {
    h.complete_task(Request::new(CompleteTaskRequest {
        worker_id: w.into(),
        task_id: t.task_id.clone(),
        assignment_id: t.assignment_id,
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
async fn stale_reports_cannot_replace_a_same_worker_retry() {
    let (h, w) = setup().await;
    submit(&h).await;
    let old = poll(&h, &w).await;
    let failure = || {
        Request::new(FailTaskRequest {
            worker_id: w.clone(),
            task_id: old.task_id.clone(),
            assignment_id: old.assignment_id,
            error: "retry".into(),
        })
    };
    h.fail_task(failure()).await.unwrap();
    assert_eq!(
        h.fail_task(failure()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let new = poll(&h, &w).await;
    assert_eq!((old.attempt, new.attempt), (0, 1));
    assert_eq!(old.task_id, new.task_id);
    assert_ne!(old.assignment_id, new.assignment_id);
    assert!(!start(&h, &w, &old).await);
    assert!(start(&h, &w, &new).await);
    assert!(h.fail_task(failure()).await.is_err());
    assert!(complete(&h, &w, &old, 7).await.is_err());
    assert!(h
        .get_object(Request::new(GetObjectRequest {
            object_id: new.output_id.clone()
        }))
        .await
        .is_err());
    complete(&h, &w, &new, 9).await.unwrap();
    assert!(!start(&h, &w, &new).await);
    assert_eq!(
        complete(&h, &w, &new, 7).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        h.get_object(Request::new(GetObjectRequest {
            object_id: new.output_id
        }))
        .await
        .unwrap()
        .into_inner()
        .data,
        [9]
    );
}

#[tokio::test]
async fn wrong_output_cannot_overwrite_another_object() {
    let (h, w) = setup().await;
    submit(&h).await;
    let lease = poll(&h, &w).await;
    let mut wrong = lease.clone();
    wrong.output_id = ObjectId::new().to_string();
    h.put_object(Request::new(PutObjectRequest {
        object_id: wrong.output_id.clone(),
        data: vec![42],
    }))
    .await
    .unwrap();
    assert!(complete(&h, &w, &wrong, 7).await.is_err());
    assert_eq!(
        h.get_object(Request::new(GetObjectRequest {
            object_id: wrong.output_id
        }))
        .await
        .unwrap()
        .into_inner()
        .data,
        [42]
    );
    complete(&h, &w, &lease, 9).await.unwrap();
}

#[tokio::test]
async fn constructor_survives_cleanup_until_restart_budget_exhausted() {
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
    assert_eq!(h.cleanup_terminal_metadata(0).await.objects_removed, 0);
    h.submit_actor_task(call()).await.unwrap();
    let first = poll(&h, &w).await;
    assert_eq!(h.cleanup_terminal_metadata(0).await.objects_removed, 0);
    complete(&h, &w, &first, 5).await.unwrap();
    assert_eq!(h.cleanup_terminal_metadata(0).await.objects_removed, 1);
    h.submit_actor_task(call()).await.unwrap();
    let second = poll(&h, &w).await;
    assert_eq!(second.constructor_dependencies, vec![p.output_id.clone()]);
    h.cleanup_terminal_metadata(0).await;
    let input = || {
        Request::new(GetObjectRequest {
            object_id: p.output_id.clone(),
        })
    };
    assert_eq!(h.get_object(input()).await.unwrap().into_inner().data, [4]);
    complete(&h, &w, &second, 6).await.unwrap();
    h.unregister_worker(Request::new(UnregisterWorkerRequest { worker_id: w }))
        .await
        .unwrap();
    h.cleanup_terminal_metadata(0).await;
    let replacement = WorkerId::new().to_string();
    h.register_worker(Request::new(RegisterWorkerRequest {
        worker_id: replacement.clone(),
        slots: 1,
    }))
    .await
    .unwrap();
    h.submit_actor_task(call()).await.unwrap();
    let third = poll(&h, &replacement).await;
    assert_eq!(h.get_object(input()).await.unwrap().into_inner().data, [4]);
    complete(&h, &replacement, &third, 7).await.unwrap();
    h.unregister_worker(Request::new(UnregisterWorkerRequest {
        worker_id: replacement,
    }))
    .await
    .unwrap();
    h.cleanup_terminal_metadata(0).await;
    assert_eq!(
        h.get_object(input()).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
}

#[tokio::test]
async fn unstarted_assignment_cannot_report_results() {
    let (h, w) = setup().await;
    submit(&h).await;
    let lease = h
        .poll_task(Request::new(PollTaskRequest {
            worker_id: w.clone(),
            capacity: 1,
        }))
        .await
        .unwrap()
        .into_inner()
        .tasks
        .pop()
        .unwrap();
    assert!(complete(&h, &w, &lease, 1).await.is_err());
    assert!(h
        .fail_task(Request::new(FailTaskRequest {
            worker_id: w.clone(),
            task_id: lease.task_id.clone(),
            assignment_id: lease.assignment_id,
            error: "early".into(),
        }))
        .await
        .is_err());
    let mut unknown = lease.clone();
    unknown.task_id = mini_ray_core::TaskId::new().to_string();
    assert!(!start(&h, &w, &unknown).await);
    assert!(start(&h, &w, &lease).await);
    assert!(!start(&h, &WorkerId::new().to_string(), &lease).await);
    assert!(start(&h, &w, &lease).await);
    complete(&h, &w, &lease, 2).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn polling_during_submission_and_exhausted_recovery() {
    let (h, owner) = setup().await;
    let replacement = WorkerId::new().to_string();
    h.register_worker(Request::new(RegisterWorkerRequest {
        worker_id: replacement.clone(),
        slots: 1,
    }))
    .await
    .unwrap();
    let id = ActorId::new().to_string();
    h.create_actor(Request::new(CreateActorRequest {
        actor_id: id.clone(),
        actor_type: "Counter".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    let first = h.clone();
    let actor = id.clone();
    let submit = tokio::spawn(async move {
        first
            .submit_actor_task(Request::new(SubmitActorTaskRequest {
                actor_id: actor,
                method_id: "increment".into(),
                output_id: ObjectId::new().to_string(),
                max_retries: 1,
                ..Default::default()
            }))
            .await
            .unwrap()
    });
    let request = |worker: &str| {
        Request::new(PollTaskRequest {
            worker_id: worker.into(),
            capacity: 1,
        })
    };
    let mut tasks = h
        .poll_task(request(&owner))
        .await
        .unwrap()
        .into_inner()
        .tasks;
    let submitted = submit.await.unwrap().into_inner();
    if tasks.is_empty() {
        tasks = h
            .poll_task(request(&owner))
            .await
            .unwrap()
            .into_inner()
            .tasks;
    }
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].actor_id, id);
    assert_eq!(tasks[0].task_id, submitted.task_id);
    assert_eq!(tasks[0].method_id, "increment");
    let removal = h.clone();
    let unregister = tokio::spawn(async move {
        removal
            .unregister_worker(Request::new(UnregisterWorkerRequest { worker_id: owner }))
            .await
            .unwrap()
    });
    assert!(h
        .poll_task(request(&replacement))
        .await
        .unwrap()
        .into_inner()
        .tasks
        .is_empty());
    unregister.await.unwrap();
    assert!(h
        .poll_task(request(&replacement))
        .await
        .unwrap()
        .into_inner()
        .tasks
        .is_empty());
    let error = h
        .get_object(Request::new(GetObjectRequest {
            object_id: submitted.output_id,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}
