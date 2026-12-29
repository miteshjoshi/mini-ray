use mini_ray_client::Client;
use mini_ray_core::Result;
use mini_ray_runtime::{ActorRegistry, TaskRegistry};
use mini_ray_worker::{Worker, WorkerConfig};
use std::net::{SocketAddr, TcpListener};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

#[derive(Debug)]
struct Counter {
    value: u64,
}

async fn start_head() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    tokio::spawn(async move {
        mini_ray_head::serve(address).await.unwrap();
    });

    address
}

async fn connect_client(address: SocketAddr) -> Client {
    let endpoint = format!("http://{address}");
    for _ in 0..50 {
        if let Ok(client) = Client::connect(&endpoint).await {
            return client;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("head server did not start at {endpoint}");
}

#[tokio::test]
async fn task_runs_end_to_end() -> Result<()> {
    let address = start_head().await;
    let client = connect_client(address).await;
    let mut registry = TaskRegistry::new();
    registry.register_unary("add_one", |value: u64| value + 1)?;
    let mut worker =
        Worker::connect(WorkerConfig::new(format!("http://{address}"), 1), registry).await?;
    worker.register().await?;

    let input = client.put(41u64).await?;
    let output = client.submit::<u64, u64>("add_one", vec![input]).await?;

    assert_eq!(worker.poll_and_execute_once().await?, 1);
    assert_eq!(client.get(output).await?, 42u64);
    Ok(())
}

#[tokio::test]
async fn normal_tasks_execute_concurrently_across_worker_slots() -> Result<()> {
    let address = start_head().await;
    let client = connect_client(address).await;
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let mut registry = TaskRegistry::new();
    registry.register_nullary("observe_concurrency", {
        let active = active.clone();
        let max_active = max_active.clone();
        move || {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            max_active.fetch_max(current, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(100));
            active.fetch_sub(1, Ordering::SeqCst);
            current as u64
        }
    })?;
    let mut worker =
        Worker::connect(WorkerConfig::new(format!("http://{address}"), 2), registry).await?;
    worker.register().await?;

    let first = client
        .submit_refs::<u64>("observe_concurrency", vec![])
        .await?;
    let second = client
        .submit_refs::<u64>("observe_concurrency", vec![])
        .await?;

    assert_eq!(worker.poll_and_execute_once().await?, 2);
    assert!(max_active.load(Ordering::SeqCst) >= 2);
    assert!(client.get(first).await? >= 1);
    assert!(client.get(second).await? >= 1);
    Ok(())
}

#[tokio::test]
async fn actor_preserves_state_end_to_end() -> Result<()> {
    let address = start_head().await;
    let client = connect_client(address).await;
    let tasks = TaskRegistry::new();
    let mut actors = ActorRegistry::new();
    actors.register_constructor_unary("Counter", |initial: u64| Counter { value: initial })?;
    actors.register_method_unary(
        "Counter",
        "increment",
        |counter: &mut Counter, delta: u64| {
            counter.value += delta;
            counter.value
        },
    )?;
    let mut worker = Worker::connect_with_actors(
        WorkerConfig::new(format!("http://{address}"), 1),
        tasks,
        actors,
    )
    .await?;
    worker.register().await?;

    let initial = client.put(10u64).await?;
    let counter = client
        .create_actor::<Counter, u64>("Counter", vec![initial])
        .await?;

    let first_delta = client.put(2u64).await?;
    let first = client
        .call_actor::<Counter, u64, u64>(counter, "increment", vec![first_delta])
        .await?;
    assert_eq!(worker.poll_and_execute_once().await?, 1);
    assert_eq!(client.get(first).await?, 12u64);

    let second_delta = client.put(5u64).await?;
    let second = client
        .call_actor::<Counter, u64, u64>(counter, "increment", vec![second_delta])
        .await?;
    assert_eq!(worker.poll_and_execute_once().await?, 1);
    assert_eq!(client.get(second).await?, 17u64);
    Ok(())
}

async fn counter(url: &str) -> Worker {
    let mut actors = ActorRegistry::new();
    actors
        .register_constructor_unary("Counter", |x: u64| x)
        .unwrap();
    actors
        .register_method_unary("Counter", "increment", |x: &mut u64, n: u64| {
            *x += n;
            *x
        })
        .unwrap();
    let mut w = Worker::connect_with_actors(WorkerConfig::new(url, 1), TaskRegistry::new(), actors)
        .await
        .unwrap();
    w.register().await.unwrap();
    w
}

#[tokio::test]
async fn queued_calls_preserve_actor_state() {
    let address = start_head().await;
    let c = connect_client(address).await;
    let url = format!("http://{address}");
    let (mut a, mut b) = (counter(&url).await, counter(&url).await);
    let actor = c
        .create_actor_with_restarts::<u64, _>("Counter", vec![c.put(10u64).await.unwrap()], 1)
        .await
        .unwrap();
    let mut outputs = Vec::new();
    for n in [2u64, 5] {
        outputs.push(
            c.call_actor::<_, _, u64>(actor, "increment", vec![c.put(n).await.unwrap()])
                .await
                .unwrap(),
        );
    }
    assert_eq!(a.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(outputs[0]).await.unwrap(), 12);
    assert_eq!(b.poll_and_execute_once().await.unwrap(), 0);
    assert_eq!(a.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(outputs[1]).await.unwrap(), 17);
    let third = c
        .call_actor::<_, _, u64>(actor, "increment", vec![c.put(1u64).await.unwrap()])
        .await
        .unwrap();
    assert_eq!(b.poll_and_execute_once().await.unwrap(), 0);
    assert_eq!(a.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(third).await.unwrap(), 18);

    let mut other = counter(&url).await;
    let mut queued = Vec::new();
    for n in [3u64, 4] {
        queued.push(
            c.call_actor::<_, _, u64>(actor, "increment", vec![c.put(n).await.unwrap()])
                .await
                .unwrap(),
        );
    }
    a.unregister().await.unwrap();
    assert_eq!(b.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(queued[0]).await.unwrap(), 13);
    assert_eq!(other.poll_and_execute_once().await.unwrap(), 0);
    assert_eq!(b.poll_and_execute_once().await.unwrap(), 1);
    assert_eq!(c.get(queued[1]).await.unwrap(), 17);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_work_cannot_be_stolen() {
    let address = start_head().await;
    let c = connect_client(address).await;
    let url = format!("http://{address}");
    let starts = Arc::new(AtomicUsize::new(0));
    let mut registry = TaskRegistry::new();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let rx = std::sync::Mutex::new(rx);
    let observed = starts.clone();
    registry
        .register_nullary("run", move || {
            observed.fetch_add(1, Ordering::SeqCst);
            rx.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            1u64
        })
        .unwrap();
    let mut a = Worker::connect(WorkerConfig::new(&url, 2), registry)
        .await
        .unwrap();
    let mut registry = TaskRegistry::new();
    registry.register_nullary("run", || 2u64).unwrap();
    let mut b = Worker::connect(WorkerConfig::new(&url, 1), registry)
        .await
        .unwrap();
    a.register().await.unwrap();
    b.register().await.unwrap();
    let first = c.submit_refs::<u64>("run", vec![]).await.unwrap();
    let second = c.submit_refs::<u64>("run", vec![]).await.unwrap();
    let (old, ()) = tokio::join!(a.poll_and_execute_once(), async {
        tokio::time::timeout(Duration::from_secs(3), async {
            while starts.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(b.poll_and_execute_once().await.unwrap(), 0);
        tx.send(()).unwrap();
        tx.send(()).unwrap();
    });
    assert_eq!(old.unwrap(), 2);
    let mut values = [c.get(first).await.unwrap(), c.get(second).await.unwrap()];
    values.sort();
    assert_eq!(values, [1, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_skips_a_lease_stolen_before_start() -> Result<()> {
    let address = start_head().await;
    let client = connect_client(address).await;
    let url = format!("http://{address}");

    // An actor call runs inline, leaving the second lease in A's batch queued.
    let entered = Arc::new(tokio::sync::Notify::new());
    let signal = entered.clone();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let wait = std::sync::Mutex::new(wait);
    let mut actors = ActorRegistry::new();
    actors.register_constructor_unary("Counter", |x: u64| x)?;
    actors.register_method_unary("Counter", "hold", move |x: &mut u64, n: u64| {
        signal.notify_one();
        tokio::task::block_in_place(|| {
            wait.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        });
        *x += n;
        *x
    })?;
    let starts = Arc::new(AtomicUsize::new(0));
    let observed = starts.clone();
    let mut tasks = TaskRegistry::new();
    tasks.register_nullary("queued", move || {
        observed.fetch_add(1, Ordering::SeqCst);
        1u64
    })?;
    let mut a = Worker::connect_with_actors(WorkerConfig::new(&url, 2), tasks, actors).await?;
    let mut tasks = TaskRegistry::new();
    tasks.register_nullary("queued", || 2u64)?;
    let mut b = Worker::connect(WorkerConfig::new(&url, 1), tasks).await?;
    a.register().await?;
    b.register().await?;

    let actor = client
        .create_actor::<u64, _>("Counter", vec![client.put(10u64).await?])
        .await?;
    let held = client
        .call_actor::<_, _, u64>(actor, "hold", vec![client.put(3u64).await?])
        .await?;
    let queued = client.submit_refs::<u64>("queued", vec![]).await?;
    let batch = tokio::spawn(async move { a.poll_and_execute_once().await });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    assert_eq!(b.poll_and_execute_once().await?, 1);
    release.send(()).unwrap();
    assert_eq!(batch.await.unwrap()?, 1);
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    assert_eq!(client.get(held).await?, 13);
    assert_eq!(client.get(queued).await?, 2);
    Ok(())
}
