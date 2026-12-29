use mini_ray_core::{ActorId, MiniRayError, ObjectId, Result, TaskId, TaskSpec, WorkerId};
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

// Emit decisions where the head changes state. Never format a spec, handler
// error or payload: only identifiers and controlled lifecycle fields belong here.
macro_rules! task_event {
    ($event:expr, $spec:expr, $($fields:tt)*) => {{
        let spec = &$spec;
        tracing::info!(
            target: "mini_ray::lifecycle",
            source = "head", event = $event,
            task_id = %spec.task_id, attempt = spec.attempt,
            actor_id = spec.actor_id.map(tracing::field::display),
            actor_sequence = spec.actor_sequence,
            $($fields)*
        );
    }};
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskState {
    Pending,
    Ready,
    Leased(WorkerId),
    Running(WorkerId),
    Finished,
    Failed(String),
}

#[derive(Debug, Clone)]
pub struct TaskRecord {
    pub spec: TaskSpec,
    pub state: TaskState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRecord {
    pub available: bool,
    pub ref_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerExpiry {
    pub worker_id: WorkerId,
    pub released_actors: Vec<ActorId>,
    pub retried_tasks: Vec<TaskId>,
    pub failed_tasks: Vec<TaskId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanedTask {
    pub task_id: TaskId,
    pub output_id: Option<ObjectId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResourcePressure {
    #[default]
    Unknown,
    Low,
    Moderate,
    High,
    Critical,
}

impl ResourcePressure {
    pub fn from_wire(value: u32) -> Self {
        match value {
            1 => Self::Low,
            2 => Self::Moderate,
            3 => Self::High,
            4 => Self::Critical,
            _ => Self::Unknown,
        }
    }

    pub fn as_wire(self) -> u32 {
        match self {
            Self::Unknown => 0,
            Self::Low => 1,
            Self::Moderate => 2,
            Self::High => 3,
            Self::Critical => 4,
        }
    }

    fn blocks_new_leases(self) -> bool {
        matches!(self, Self::High | Self::Critical)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkerResourceUsage {
    pub running: u32,
    pub queued: u32,
    pub memory_used_bytes: u64,
    pub memory_total_bytes: u64,
    pub memory_pressure: ResourcePressure,
    pub disk_used_bytes: u64,
    pub disk_total_bytes: u64,
    pub disk_pressure: ResourcePressure,
}

impl WorkerResourceUsage {
    fn blocks_new_leases(&self) -> bool {
        self.memory_pressure.blocks_new_leases() || self.disk_pressure.blocks_new_leases()
    }
}

#[derive(Debug, Clone)]
struct WorkerRecord {
    slots: usize,
    last_heartbeat: Instant,
    leased: VecDeque<TaskId>,
    resource_usage: WorkerResourceUsage,
}

#[derive(Debug)]
pub struct Scheduler {
    tasks: HashMap<TaskId, TaskRecord>,
    terminal_tasks: VecDeque<TaskId>,
    ready: VecDeque<TaskId>,
    objects: HashMap<ObjectId, ObjectRecord>,
    workers: HashMap<WorkerId, WorkerRecord>,
    actor_owners: HashMap<ActorId, WorkerId>,
    last_assignment: u64,
    heartbeat_timeout: Duration,
}

impl Scheduler {
    pub fn new(heartbeat_timeout: Duration) -> Self {
        Self {
            tasks: HashMap::new(),
            terminal_tasks: VecDeque::new(),
            ready: VecDeque::new(),
            objects: HashMap::new(),
            workers: HashMap::new(),
            actor_owners: HashMap::new(),
            last_assignment: 0,
            heartbeat_timeout,
        }
    }

    pub fn register_worker(&mut self, worker_id: WorkerId, slots: usize) {
        // Re-registering must not discard outstanding leases or pressure data.
        if let Some(worker) = self.workers.get_mut(&worker_id) {
            worker.slots = slots.max(1);
            worker.last_heartbeat = Instant::now();
            return;
        }
        self.workers.insert(
            worker_id,
            WorkerRecord {
                slots: slots.max(1),
                last_heartbeat: Instant::now(),
                leased: VecDeque::new(),
                resource_usage: WorkerResourceUsage::default(),
            },
        );
    }

    pub fn heartbeat(&mut self, worker_id: WorkerId) {
        if let Some(worker) = self.workers.get_mut(&worker_id) {
            worker.last_heartbeat = Instant::now();
        }
    }

    pub fn heartbeat_with_resources(
        &mut self,
        worker_id: WorkerId,
        resource_usage: WorkerResourceUsage,
    ) {
        if let Some(worker) = self.workers.get_mut(&worker_id) {
            worker.last_heartbeat = Instant::now();
            worker.resource_usage = resource_usage;
        }
    }

    pub fn worker_resource_usage(&self, worker_id: WorkerId) -> Option<WorkerResourceUsage> {
        self.workers
            .get(&worker_id)
            .map(|worker| worker.resource_usage.clone())
    }

    pub fn submit(&mut self, mut spec: TaskSpec) -> Result<()> {
        if self.tasks.contains_key(&spec.task_id) {
            return Err(MiniRayError::Scheduler(format!(
                "task {} already exists",
                spec.task_id
            )));
        }
        if spec
            .target_worker
            .is_some_and(|worker_id| !self.workers.contains_key(&worker_id))
        {
            spec.target_worker = None;
        }

        for dependency in &spec.dependencies {
            self.retain_object(*dependency);
        }

        let failed_input = spec
            .dependencies
            .iter()
            .find(|input| !self.is_available(**input) && self.output_failure(**input).is_some());
        let state = if let Some(input) = failed_input {
            task_event!("failed", spec, cause = "dependency");
            TaskState::Failed(format!("dependency {input} failed"))
        } else if self.dependencies_ready(&spec) {
            self.ready.push_back(spec.task_id);
            TaskState::Ready
        } else {
            TaskState::Pending
        };

        let task_id = spec.task_id;
        let failed = matches!(state, TaskState::Failed(_));
        self.tasks.insert(task_id, TaskRecord { spec, state });
        if failed {
            self.record_terminal_task(task_id);
        }
        Ok(())
    }

    pub fn object_available(&mut self, object_id: ObjectId) {
        self.objects
            .entry(object_id)
            .and_modify(|object| object.available = true)
            .or_insert(ObjectRecord {
                available: true,
                ref_count: 0,
            });
        let newly_ready: Vec<TaskId> = self
            .tasks
            .iter()
            .filter_map(|(task_id, record)| {
                if record.state == TaskState::Pending && self.dependencies_ready(&record.spec) {
                    Some(*task_id)
                } else {
                    None
                }
            })
            .collect();

        for task_id in newly_ready {
            if let Some(record) = self.tasks.get_mut(&task_id) {
                record.state = TaskState::Ready;
                self.ready.push_back(task_id);
            }
        }
    }

    pub fn lease_tasks(&mut self, worker_id: WorkerId, capacity: usize) -> Result<Vec<TaskSpec>> {
        let worker = self
            .workers
            .get(&worker_id)
            .ok_or_else(|| MiniRayError::Scheduler(format!("unknown worker {worker_id}")))?;
        if worker.resource_usage.blocks_new_leases() {
            return Ok(Vec::new());
        }
        let available = worker
            .slots
            .saturating_sub(worker.leased.len())
            .min(capacity);

        let mut assigned = Vec::new();
        for _ in 0..available {
            let Some((task_id, previous)) = self
                .pop_ready_for_worker(worker_id)
                .map(|id| (id, None))
                .or_else(|| {
                    self.steal_from_busiest(worker_id)
                        .map(|(id, owner)| (id, Some(owner)))
                })
            else {
                break;
            };
            if let Some(record) = self.tasks.get_mut(&task_id) {
                if let Some(actor) = record.spec.actor_id {
                    self.actor_owners.entry(actor).or_insert(worker_id);
                }
                self.last_assignment += 1;
                let old_assignment_id = record.spec.assignment_id;
                record.spec.assignment_id = self.last_assignment;
                record.state = TaskState::Leased(worker_id);
                if let Some(old_worker_id) = previous {
                    task_event!("stolen", record.spec, worker_id = %worker_id,
                        old_worker_id = %old_worker_id, new_worker_id = %worker_id,
                        old_assignment_id, assignment_id = self.last_assignment);
                }
                task_event!("leased", record.spec, worker_id = %worker_id, assignment_id = self.last_assignment);
                assigned.push(record.spec.clone());
            }
            if let Some(worker) = self.workers.get_mut(&worker_id) {
                worker.leased.push_back(task_id);
            }
        }

        Ok(assigned)
    }

    pub fn mark_running(
        &mut self,
        worker_id: WorkerId,
        task_id: TaskId,
        assignment_id: u64,
    ) -> Result<()> {
        let Some(record) = self.tasks.get_mut(&task_id) else {
            self.rejected("start_rejected", worker_id, task_id, assignment_id);
            return Err(MiniRayError::Scheduler(format!("unknown task {task_id}")));
        };
        if record.spec.assignment_id == assignment_id {
            match record.state {
                TaskState::Leased(owner) if owner == worker_id => {
                    record.state = TaskState::Running(worker_id);
                    task_event!("started", record.spec, worker_id = %worker_id, assignment_id);
                    return Ok(());
                }
                // A retry after a lost acknowledgement confirms the same start.
                TaskState::Running(owner) if owner == worker_id => {
                    task_event!("start_repeated", record.spec, worker_id = %worker_id, assignment_id);
                    return Ok(());
                }
                _ => {}
            }
        }
        self.rejected("start_rejected", worker_id, task_id, assignment_id);
        Err(MiniRayError::Scheduler(format!(
            "task {task_id} is not leased to worker {worker_id} for assignment {assignment_id}"
        )))
    }

    pub fn complete(
        &mut self,
        worker_id: WorkerId,
        task_id: TaskId,
        assignment_id: u64,
        output_id: ObjectId,
    ) -> Result<()> {
        self.validate_completion(worker_id, task_id, assignment_id, output_id)?;
        self.remove_worker_lease(worker_id, task_id);
        if let Some(record) = self.tasks.get_mut(&task_id) {
            record.state = TaskState::Finished;
            task_event!("completed", record.spec, worker_id = %worker_id, assignment_id);
        }
        self.object_available(output_id);
        self.record_terminal_task(task_id);
        Ok(())
    }

    pub fn validate_completion(
        &self,
        worker_id: WorkerId,
        task_id: TaskId,
        assignment_id: u64,
        output_id: ObjectId,
    ) -> Result<()> {
        let record = self
            .running_assignment(worker_id, task_id, assignment_id)
            .inspect_err(|_| {
                self.rejected("completion_rejected", worker_id, task_id, assignment_id)
            })?;
        if record.spec.output_id != output_id {
            self.rejected("output_rejected", worker_id, task_id, assignment_id);
            return Err(MiniRayError::Scheduler(format!(
                "incorrect output for task {task_id}"
            )));
        }
        Ok(())
    }

    pub fn fail(
        &mut self,
        worker_id: WorkerId,
        task_id: TaskId,
        assignment_id: u64,
        error: String,
    ) -> Result<()> {
        self.running_assignment(worker_id, task_id, assignment_id)
            .inspect_err(|_| {
                self.rejected("failure_rejected", worker_id, task_id, assignment_id)
            })?;
        self.remove_worker_lease(worker_id, task_id);
        let record = self
            .tasks
            .get_mut(&task_id)
            .ok_or_else(|| MiniRayError::Scheduler(format!("unknown task {task_id}")))?;
        task_event!("failure_reported", record.spec, worker_id = %worker_id, assignment_id);
        if record.spec.attempt < record.spec.max_retries {
            task_event!("retry_scheduled", record.spec, worker_id = %worker_id,
                assignment_id, next_attempt = record.spec.attempt + 1);
            record.spec.attempt += 1;
            record.state = TaskState::Ready;
            self.ready.push_back(task_id);
        } else {
            record.state = TaskState::Failed(error);
            task_event!("failed", record.spec, worker_id = %worker_id, assignment_id);
            self.record_terminal_task(task_id);
        }
        Ok(())
    }

    pub fn fail_tasks(&mut self, task_ids: &[TaskId], error: String) -> Vec<TaskId> {
        let mut failed = Vec::new();

        for task_id in task_ids {
            let Some(state) = self.tasks.get(task_id).map(|record| record.state.clone()) else {
                continue;
            };

            match state {
                TaskState::Finished | TaskState::Failed(_) => {}
                TaskState::Pending | TaskState::Ready => {
                    self.ready.retain(|ready| ready != task_id);
                    if let Some(record) = self.tasks.get_mut(task_id) {
                        record.state = TaskState::Failed(error.clone());
                        task_event!("failed", record.spec, cause = "cancelled");
                        failed.push(*task_id);
                        self.record_terminal_task(*task_id);
                    }
                }
                TaskState::Leased(worker_id) | TaskState::Running(worker_id) => {
                    self.remove_worker_lease(worker_id, *task_id);
                    if let Some(record) = self.tasks.get_mut(task_id) {
                        record.state = TaskState::Failed(error.clone());
                        task_event!("failed", record.spec, cause = "cancelled",
                            worker_id = %worker_id, assignment_id = record.spec.assignment_id);
                        failed.push(*task_id);
                        self.record_terminal_task(*task_id);
                    }
                }
            }
        }

        failed
    }

    pub fn task_state(&self, task_id: TaskId) -> Option<TaskState> {
        self.tasks.get(&task_id).map(|record| record.state.clone())
    }

    pub fn output_failure(&self, output_id: ObjectId) -> Option<(TaskId, String)> {
        self.tasks.iter().find_map(|(task_id, record)| {
            if record.spec.output_id == output_id {
                if let TaskState::Failed(error) = &record.state {
                    Some((*task_id, error.clone()))
                } else {
                    None
                }
            } else {
                None
            }
        })
    }

    pub fn forget_object(&mut self, object_id: ObjectId) {
        self.objects.remove(&object_id);
    }

    pub fn retain_object(&mut self, object_id: ObjectId) {
        self.objects
            .entry(object_id)
            .and_modify(|object| object.ref_count += 1)
            .or_insert(ObjectRecord {
                available: false,
                ref_count: 1,
            });
    }

    pub fn release_object(&mut self, object_id: ObjectId) {
        if let Some(object) = self.objects.get_mut(&object_id) {
            object.ref_count = object.ref_count.saturating_sub(1);
        }
    }

    pub fn object_record(&self, object_id: ObjectId) -> Option<ObjectRecord> {
        self.objects.get(&object_id).cloned()
    }

    pub fn cleanup_terminal_tasks(&mut self, retain_terminal_tasks: usize) -> Vec<CleanedTask> {
        let mut cleaned = Vec::new();
        let mut checked = 0;
        let terminal_count = self.terminal_tasks.len();

        while self.terminal_tasks.len() > retain_terminal_tasks && checked < terminal_count {
            checked += 1;
            let Some(task_id) = self.terminal_tasks.pop_front() else {
                break;
            };
            let Some(record) = self.tasks.get(&task_id) else {
                continue;
            };
            if !matches!(record.state, TaskState::Finished | TaskState::Failed(_)) {
                continue;
            }

            let output_id = record.spec.output_id;
            let is_finished = matches!(record.state, TaskState::Finished);
            if self.object_ref_count(output_id) > 0 {
                self.terminal_tasks.push_back(task_id);
                continue;
            }
            self.tasks.remove(&task_id);
            if is_finished {
                self.forget_object(output_id);
            }
            cleaned.push(CleanedTask {
                task_id,
                output_id: is_finished.then_some(output_id),
            });
        }

        cleaned
    }

    pub fn force_worker_last_heartbeat(&mut self, worker_id: WorkerId, last_heartbeat: Instant) {
        if let Some(worker) = self.workers.get_mut(&worker_id) {
            worker.last_heartbeat = last_heartbeat;
        }
    }

    pub fn expire_workers(&mut self) -> Vec<WorkerExpiry> {
        let now = Instant::now();
        let expired: Vec<WorkerId> = self
            .workers
            .iter()
            .filter_map(|(worker_id, worker)| {
                if now.duration_since(worker.last_heartbeat) > self.heartbeat_timeout {
                    Some(*worker_id)
                } else {
                    None
                }
            })
            .collect();

        let mut expiries = Vec::with_capacity(expired.len());
        for worker_id in expired {
            tracing::info!(target: "mini_ray::lifecycle", source = "head", event = "worker_expired", worker_id = %worker_id);
            if let Some(expiry) = self.release_worker(
                worker_id,
                "worker heartbeat expired".to_string(),
                "lease_expired",
            ) {
                expiries.push(expiry);
            }
        }
        expiries
    }

    pub fn remove_worker(
        &mut self,
        worker_id: WorkerId,
        failure_reason: String,
    ) -> Option<WorkerExpiry> {
        self.release_worker(worker_id, failure_reason, "lease_released")
    }

    fn release_worker(
        &mut self,
        worker_id: WorkerId,
        failure_reason: String,
        event: &'static str,
    ) -> Option<WorkerExpiry> {
        let worker = self.workers.remove(&worker_id)?;
        let mut expiry = WorkerExpiry {
            worker_id,
            released_actors: Vec::new(),
            retried_tasks: Vec::new(),
            failed_tasks: Vec::new(),
        };

        self.actor_owners.retain(|actor, owner| {
            if *owner == worker_id {
                expiry.released_actors.push(*actor);
                false
            } else {
                true
            }
        });
        for record in self.tasks.values_mut() {
            if record.spec.target_worker == Some(worker_id) {
                record.spec.target_worker = None;
            }
        }

        for task_id in worker.leased {
            if let Some(record) = self.tasks.get_mut(&task_id) {
                if matches!(record.state, TaskState::Leased(_) | TaskState::Running(_)) {
                    let assignment_id = record.spec.assignment_id;
                    task_event!(event, record.spec, worker_id = %worker_id, assignment_id);
                    if record.spec.attempt < record.spec.max_retries {
                        task_event!("retry_scheduled", record.spec, worker_id = %worker_id,
                            assignment_id, next_attempt = record.spec.attempt + 1);
                        record.spec.attempt += 1;
                        record.state = TaskState::Ready;
                        self.ready.push_back(task_id);
                        expiry.retried_tasks.push(task_id);
                    } else {
                        record.state = TaskState::Failed(failure_reason.clone());
                        task_event!("failed", record.spec, worker_id = %worker_id, assignment_id);
                        expiry.failed_tasks.push(task_id);
                        self.record_terminal_task(task_id);
                    }
                }
            }
        }

        Some(expiry)
    }

    fn is_available(&self, id: ObjectId) -> bool {
        self.objects.get(&id).is_some_and(|object| object.available)
    }

    fn dependencies_ready(&self, spec: &TaskSpec) -> bool {
        spec.dependencies.iter().all(|id| self.is_available(*id))
    }

    fn record_terminal_task(&mut self, task_id: TaskId) {
        self.terminal_tasks.push_back(task_id);
        self.release_task_dependencies(task_id);
        let record = &self.tasks[&task_id];
        if !matches!(record.state, TaskState::Failed(_)) {
            return;
        }
        // Walk pending consumers iteratively. A retry is not terminal, and an
        // explicitly supplied object can still satisfy future submissions.
        let mut failed = VecDeque::from([record.spec.output_id]);
        let mut waiting = HashMap::<ObjectId, Vec<TaskId>>::new();
        for record in self
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Pending)
        {
            for input in &record.spec.dependencies {
                waiting.entry(*input).or_default().push(record.spec.task_id);
            }
        }
        while let Some(input) = failed.pop_front() {
            if self.is_available(input) {
                continue;
            }
            for task in waiting.remove(&input).unwrap_or_default() {
                let record = self.tasks.get_mut(&task).unwrap();
                if record.state != TaskState::Pending {
                    continue;
                }
                record.state = TaskState::Failed(format!("dependency {input} failed"));
                task_event!("failed", record.spec, cause = "dependency");
                failed.push_back(record.spec.output_id);
                self.terminal_tasks.push_back(task);
                self.release_task_dependencies(task);
            }
        }
    }

    fn release_task_dependencies(&mut self, task_id: TaskId) {
        let Some(dependencies) = self
            .tasks
            .get(&task_id)
            .map(|record| record.spec.dependencies.clone())
        else {
            return;
        };

        for dependency in dependencies {
            self.release_object(dependency);
        }
    }

    fn object_ref_count(&self, object_id: ObjectId) -> usize {
        self.objects
            .get(&object_id)
            .map(|object| object.ref_count)
            .unwrap_or(0)
    }

    fn steal_from_busiest(&mut self, thief: WorkerId) -> Option<(TaskId, WorkerId)> {
        if self
            .workers
            .get(&thief)
            .is_some_and(|worker| worker.resource_usage.blocks_new_leases())
        {
            return None;
        }

        let victim_id = self
            .workers
            .iter()
            .filter(|(worker_id, worker)| **worker_id != thief && worker.leased.len() > 1)
            .max_by_key(|(_, worker)| worker.leased.len())
            .map(|(worker_id, _)| *worker_id)?;

        let index = self
            .workers
            .get(&victim_id)?
            .leased
            .iter()
            .position(|task_id| {
                self.tasks.get(task_id).is_some_and(|record| {
                    matches!(record.state, TaskState::Leased(_))
                        && self.can_run(*task_id, record, thief)
                })
            })?;
        let victim = self.workers.get_mut(&victim_id)?;
        let task_id = victim.leased.remove(index)?;
        if let Some(record) = self.tasks.get_mut(&task_id) {
            record.state = TaskState::Ready;
        }
        Some((task_id, victim_id))
    }

    fn pop_ready_for_worker(&mut self, worker_id: WorkerId) -> Option<TaskId> {
        let index = self.ready.iter().position(|task_id| {
            self.tasks
                .get(task_id)
                .is_some_and(|record| self.can_run(*task_id, record, worker_id))
        })?;
        self.ready.remove(index)
    }

    fn can_run(&self, task_id: TaskId, record: &TaskRecord, worker_id: WorkerId) -> bool {
        let placement_matches = match record.spec.target_worker {
            Some(target) => target == worker_id,
            None => true,
        };

        // Queued calls can predate the first lease or a change of owner.
        let owner = record
            .spec
            .actor_id
            .and_then(|actor| self.actor_owners.get(&actor));
        placement_matches
            && owner.map_or(true, |owner| *owner == worker_id)
            && self.actor_turn_available(task_id, &record.spec)
    }

    fn actor_turn_available(&self, task_id: TaskId, spec: &TaskSpec) -> bool {
        match (spec.actor_id, spec.actor_sequence) {
            (Some(actor_id), Some(sequence)) => {
                self.actor_is_idle(task_id, actor_id)
                    && self.no_lower_actor_sequence_is_active(task_id, actor_id, sequence)
            }
            _ => true,
        }
    }

    fn actor_is_idle(&self, task_id: TaskId, actor_id: ActorId) -> bool {
        !self.tasks.iter().any(|(other_task_id, other)| {
            *other_task_id != task_id
                && other.spec.actor_id == Some(actor_id)
                && matches!(other.state, TaskState::Leased(_) | TaskState::Running(_))
        })
    }

    fn no_lower_actor_sequence_is_active(
        &self,
        task_id: TaskId,
        actor_id: ActorId,
        sequence: u64,
    ) -> bool {
        !self.tasks.iter().any(|(other_task_id, other)| {
            *other_task_id != task_id
                && other.spec.actor_id == Some(actor_id)
                && other
                    .spec
                    .actor_sequence
                    .is_some_and(|other_sequence| other_sequence < sequence)
                && !matches!(other.state, TaskState::Finished | TaskState::Failed(_))
        })
    }

    fn remove_worker_lease(&mut self, worker_id: WorkerId, task_id: TaskId) {
        if let Some(worker) = self.workers.get_mut(&worker_id) {
            worker.leased.retain(|leased| *leased != task_id);
        }
    }

    // The reporter may hold an older grant than the one in the task record.
    // Recover its attempt from the lease event, never from a newer assignment.
    fn rejected(
        &self,
        event: &'static str,
        worker_id: WorkerId,
        task_id: TaskId,
        assignment_id: u64,
    ) {
        let record = self.tasks.get(&task_id);
        let spec = record.map(|r| &r.spec);
        let current_assignment_id = record.and_then(|r| match r.state {
            TaskState::Ready | TaskState::Pending => None,
            _ => Some(r.spec.assignment_id),
        });
        tracing::info!(
            target: "mini_ray::lifecycle", source = "head", event,
            task_id = %task_id, worker_id = %worker_id, assignment_id,
            current_attempt = spec.map(|s| s.attempt),
            current_assignment_id,
            actor_id = spec.and_then(|s| s.actor_id).map(tracing::field::display),
            actor_sequence = spec.and_then(|s| s.actor_sequence),
        );
    }

    fn running_assignment(
        &self,
        worker_id: WorkerId,
        task_id: TaskId,
        assignment_id: u64,
    ) -> Result<&TaskRecord> {
        let record = self
            .tasks
            .get(&task_id)
            .ok_or_else(|| MiniRayError::Scheduler(format!("unknown task {task_id}")))?;
        if record.state != TaskState::Running(worker_id)
            || record.spec.assignment_id != assignment_id
        {
            return Err(MiniRayError::Scheduler(format!(
                "task {task_id} is not owned by worker {worker_id} for assignment {assignment_id}"
            )));
        }
        Ok(record)
    }
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new(Duration::from_secs(10))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn start(scheduler: &mut Scheduler, worker: WorkerId, task: TaskId) -> u64 {
        let assignment = scheduler.tasks[&task].spec.assignment_id;
        scheduler.mark_running(worker, task, assignment).unwrap();
        assignment
    }

    #[test]
    fn dependency_resolution_moves_task_to_ready() {
        let input = ObjectId::new();
        let output = ObjectId::new();
        let spec = TaskSpec::new("add_one", vec![input], output);
        let task_id = spec.task_id;
        let mut scheduler = Scheduler::default();

        scheduler.submit(spec).unwrap();
        assert_eq!(scheduler.task_state(task_id), Some(TaskState::Pending));

        scheduler.object_available(input);
        assert_eq!(scheduler.task_state(task_id), Some(TaskState::Ready));
    }

    #[test]
    fn duplicate_task_submission_is_rejected() {
        let spec = TaskSpec::new("noop", vec![], ObjectId::new());
        let mut scheduler = Scheduler::default();

        scheduler.submit(spec.clone()).unwrap();
        let err = scheduler.submit(spec).unwrap_err();

        assert!(matches!(err, MiniRayError::Scheduler(_)));
    }

    #[test]
    fn multiple_workers_get_independent_tasks() {
        let mut scheduler = Scheduler::default();
        let worker_a = WorkerId::new();
        let worker_b = WorkerId::new();
        scheduler.register_worker(worker_a, 1);
        scheduler.register_worker(worker_b, 1);

        for _ in 0..2 {
            scheduler
                .submit(TaskSpec::new("noop", vec![], ObjectId::new()))
                .unwrap();
        }

        assert_eq!(scheduler.lease_tasks(worker_a, 1).unwrap().len(), 1);
        assert_eq!(scheduler.lease_tasks(worker_b, 1).unwrap().len(), 1);
    }

    #[test]
    fn worker_under_memory_pressure_does_not_receive_new_leases() {
        let mut scheduler = Scheduler::default();
        let pressured = WorkerId::new();
        scheduler.register_worker(pressured, 1);
        scheduler.heartbeat_with_resources(
            pressured,
            WorkerResourceUsage {
                memory_pressure: ResourcePressure::High,
                ..WorkerResourceUsage::default()
            },
        );
        scheduler
            .submit(TaskSpec::new("noop", vec![], ObjectId::new()))
            .unwrap();

        assert!(scheduler.lease_tasks(pressured, 1).unwrap().is_empty());
    }

    #[test]
    fn legacy_heartbeat_preserves_last_resource_usage() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        scheduler.heartbeat_with_resources(
            worker,
            WorkerResourceUsage {
                memory_pressure: ResourcePressure::High,
                ..WorkerResourceUsage::default()
            },
        );

        scheduler.heartbeat(worker);

        assert_eq!(
            scheduler
                .worker_resource_usage(worker)
                .unwrap()
                .memory_pressure,
            ResourcePressure::High
        );
    }

    #[test]
    fn heartbeat_records_worker_load_counts() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);

        scheduler.heartbeat_with_resources(
            worker,
            WorkerResourceUsage {
                running: 2,
                queued: 3,
                ..WorkerResourceUsage::default()
            },
        );

        let usage = scheduler.worker_resource_usage(worker).unwrap();
        assert_eq!(usage.running, 2);
        assert_eq!(usage.queued, 3);
    }

    #[test]
    fn worker_under_disk_pressure_does_not_steal_leases() {
        let mut scheduler = Scheduler::default();
        let busy = WorkerId::new();
        let pressured = WorkerId::new();
        scheduler.register_worker(busy, 3);
        scheduler.register_worker(pressured, 1);
        scheduler.heartbeat_with_resources(
            pressured,
            WorkerResourceUsage {
                disk_pressure: ResourcePressure::Critical,
                ..WorkerResourceUsage::default()
            },
        );
        for _ in 0..2 {
            scheduler
                .submit(TaskSpec::new("noop", vec![], ObjectId::new()))
                .unwrap();
        }
        scheduler.lease_tasks(busy, 2).unwrap();

        assert!(scheduler.lease_tasks(pressured, 1).unwrap().is_empty());
    }

    #[test]
    fn pinned_task_only_leases_to_target_worker() {
        let mut scheduler = Scheduler::default();
        let target = WorkerId::new();
        let other = WorkerId::new();
        scheduler.register_worker(target, 1);
        scheduler.register_worker(other, 1);
        let mut spec = TaskSpec::new("actor_method", vec![], ObjectId::new());
        spec.target_worker = Some(target);
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();

        assert!(scheduler.lease_tasks(other, 1).unwrap().is_empty());
        let leased = scheduler.lease_tasks(target, 1).unwrap();

        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].task_id, task_id);
    }

    #[test]
    fn pinned_task_is_not_stolen_by_non_target_worker() {
        let mut scheduler = Scheduler::default();
        let target = WorkerId::new();
        let other = WorkerId::new();
        scheduler.register_worker(target, 2);
        scheduler.register_worker(other, 1);
        let mut pinned = TaskSpec::new("actor_method", vec![], ObjectId::new());
        pinned.target_worker = Some(target);
        scheduler.submit(pinned).unwrap();
        let leased_to_target = scheduler.lease_tasks(target, 1).unwrap();

        assert!(scheduler.lease_tasks(other, 1).unwrap().is_empty());
        assert_eq!(
            scheduler.task_state(leased_to_target[0].task_id),
            Some(TaskState::Leased(target))
        );
    }

    fn actor_task(
        actor_id: ActorId,
        sequence: u64,
        dependencies: Vec<ObjectId>,
        output_id: ObjectId,
    ) -> TaskSpec {
        let mut spec = TaskSpec::new("actor_method", dependencies, output_id);
        spec.actor_id = Some(actor_id);
        spec.actor_sequence = Some(sequence);
        spec
    }

    #[test]
    fn actor_tasks_lease_in_sequence_order() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        let actor_id = ActorId::new();
        scheduler.register_worker(worker, 2);

        let first_output = ObjectId::new();
        let first = actor_task(actor_id, 0, vec![], first_output);
        let first_id = first.task_id;
        scheduler.submit(first).unwrap();

        let second = actor_task(actor_id, 1, vec![], ObjectId::new());
        let second_id = second.task_id;
        scheduler.submit(second).unwrap();

        let first_batch = scheduler.lease_tasks(worker, 2).unwrap();
        assert_eq!(first_batch.len(), 1);
        assert_eq!(first_batch[0].task_id, first_id);

        let assignment = start(&mut scheduler, worker, first_id);
        scheduler
            .complete(worker, first_id, assignment, first_output)
            .unwrap();
        let second_batch = scheduler.lease_tasks(worker, 2).unwrap();

        assert_eq!(second_batch.len(), 1);
        assert_eq!(second_batch[0].task_id, second_id);
    }

    #[test]
    fn later_actor_task_waits_behind_pending_lower_sequence() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        let actor_id = ActorId::new();
        let dependency = ObjectId::new();
        scheduler.register_worker(worker, 2);

        let first = actor_task(actor_id, 0, vec![dependency], ObjectId::new());
        let first_id = first.task_id;
        scheduler.submit(first).unwrap();

        let second = actor_task(actor_id, 1, vec![], ObjectId::new());
        let second_id = second.task_id;
        scheduler.submit(second).unwrap();

        assert!(scheduler.lease_tasks(worker, 2).unwrap().is_empty());
        assert_eq!(scheduler.task_state(first_id), Some(TaskState::Pending));
        assert_eq!(scheduler.task_state(second_id), Some(TaskState::Ready));
    }

    #[test]
    fn later_actor_task_leases_after_lower_sequence_completes() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        let actor_id = ActorId::new();
        scheduler.register_worker(worker, 1);

        let first_output = ObjectId::new();
        let first = actor_task(actor_id, 0, vec![], first_output);
        let first_id = first.task_id;
        scheduler.submit(first).unwrap();

        let second = actor_task(actor_id, 1, vec![], ObjectId::new());
        let second_id = second.task_id;
        scheduler.submit(second).unwrap();

        assert_eq!(
            scheduler.lease_tasks(worker, 1).unwrap()[0].task_id,
            first_id
        );
        let assignment = start(&mut scheduler, worker, first_id);
        scheduler
            .complete(worker, first_id, assignment, first_output)
            .unwrap();

        let leased = scheduler.lease_tasks(worker, 1).unwrap();

        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].task_id, second_id);
    }

    #[test]
    fn later_actor_task_leases_after_lower_sequence_fails_terminally() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        let actor_id = ActorId::new();
        scheduler.register_worker(worker, 1);

        let mut first = actor_task(actor_id, 0, vec![], ObjectId::new());
        first.max_retries = 0;
        let first_id = first.task_id;
        scheduler.submit(first).unwrap();

        let second = actor_task(actor_id, 1, vec![], ObjectId::new());
        let second_id = second.task_id;
        scheduler.submit(second).unwrap();

        assert_eq!(
            scheduler.lease_tasks(worker, 1).unwrap()[0].task_id,
            first_id
        );

        let assignment = start(&mut scheduler, worker, first_id);
        scheduler
            .fail(worker, first_id, assignment, "method failed".to_string())
            .unwrap();
        let leased = scheduler.lease_tasks(worker, 1).unwrap();

        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].task_id, second_id);
    }

    #[test]
    fn different_actors_can_lease_independently() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 2);

        let first_actor = actor_task(ActorId::new(), 0, vec![], ObjectId::new());
        let first_id = first_actor.task_id;
        scheduler.submit(first_actor).unwrap();

        let second_actor = actor_task(ActorId::new(), 0, vec![], ObjectId::new());
        let second_id = second_actor.task_id;
        scheduler.submit(second_actor).unwrap();

        let leased = scheduler.lease_tasks(worker, 2).unwrap();
        let leased_ids: HashSet<TaskId> = leased.iter().map(|spec| spec.task_id).collect();

        assert_eq!(leased.len(), 2);
        assert_eq!(leased_ids, HashSet::from([first_id, second_id]));
    }

    #[test]
    fn actor_ordering_does_not_block_normal_tasks() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        let actor_id = ActorId::new();
        let dependency = ObjectId::new();
        scheduler.register_worker(worker, 2);

        scheduler
            .submit(actor_task(actor_id, 0, vec![dependency], ObjectId::new()))
            .unwrap();
        scheduler
            .submit(actor_task(actor_id, 1, vec![], ObjectId::new()))
            .unwrap();

        let normal = TaskSpec::new("noop", vec![], ObjectId::new());
        let normal_id = normal.task_id;
        scheduler.submit(normal).unwrap();

        let leased = scheduler.lease_tasks(worker, 2).unwrap();

        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].task_id, normal_id);
    }

    #[test]
    fn leasing_marks_task_as_leased_to_worker() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let spec = TaskSpec::new("noop", vec![], ObjectId::new());
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();

        let leased = scheduler.lease_tasks(worker, 1).unwrap();

        assert_eq!(leased.len(), 1);
        assert_eq!(
            scheduler.task_state(task_id),
            Some(TaskState::Leased(worker))
        );
    }

    #[test]
    fn unknown_worker_cannot_lease_tasks() {
        let mut scheduler = Scheduler::default();
        let err = scheduler.lease_tasks(WorkerId::new(), 1).unwrap_err();

        assert!(matches!(err, MiniRayError::Scheduler(_)));
    }

    #[test]
    fn wrong_worker_cannot_mark_task_running() {
        let mut scheduler = Scheduler::default();
        let owner = WorkerId::new();
        let other = WorkerId::new();
        scheduler.register_worker(owner, 1);
        scheduler.register_worker(other, 1);
        scheduler
            .submit(TaskSpec::new("noop", vec![], ObjectId::new()))
            .unwrap();
        let task_id = scheduler.lease_tasks(owner, 1).unwrap()[0].task_id;

        let err = scheduler
            .mark_running(other, task_id, scheduler.tasks[&task_id].spec.assignment_id)
            .unwrap_err();

        assert!(matches!(err, MiniRayError::Scheduler(_)));
        assert_eq!(
            scheduler.task_state(task_id),
            Some(TaskState::Leased(owner))
        );
    }

    #[test]
    fn idle_worker_steals_queued_not_running_task() {
        let mut scheduler = Scheduler::default();
        let busy = WorkerId::new();
        let idle = WorkerId::new();
        scheduler.register_worker(busy, 4);
        scheduler.register_worker(idle, 1);

        for _ in 0..3 {
            scheduler
                .submit(TaskSpec::new("noop", vec![], ObjectId::new()))
                .unwrap();
        }
        let leased = scheduler.lease_tasks(busy, 3).unwrap();
        scheduler
            .mark_running(busy, leased[0].task_id, leased[0].assignment_id)
            .unwrap();

        let stolen = scheduler.lease_tasks(idle, 1).unwrap();
        assert_eq!(stolen.len(), 1);
        assert_ne!(stolen[0].task_id, leased[0].task_id);
        let original = leased
            .iter()
            .find(|t| t.task_id == stolen[0].task_id)
            .unwrap();
        assert_eq!(original.attempt, stolen[0].attempt);
        assert_ne!(original.assignment_id, stolen[0].assignment_id);
        assert!(scheduler
            .mark_running(busy, original.task_id, original.assignment_id)
            .is_err());
        assert!(scheduler
            .mark_running(idle, original.task_id, original.assignment_id)
            .is_err());
        scheduler
            .mark_running(idle, stolen[0].task_id, stolen[0].assignment_id)
            .unwrap();
        assert_eq!(
            scheduler.task_state(leased[0].task_id),
            Some(TaskState::Running(busy))
        );
    }

    #[test]
    fn returning_to_the_same_worker_does_not_revive_an_old_assignment() {
        let mut scheduler = Scheduler::default();
        let a = WorkerId::new();
        let b = WorkerId::new();
        scheduler.register_worker(a, 3);
        scheduler.register_worker(b, 2);
        let input = ObjectId::new();
        scheduler.object_available(input);
        for _ in 0..3 {
            scheduler
                .submit(TaskSpec::new("noop", vec![input], ObjectId::new()))
                .unwrap();
        }

        // Steal two queued tasks so the first is eligible to be stolen back.
        let original = scheduler.lease_tasks(a, 3).unwrap();
        let stolen = scheduler.lease_tasks(b, 2).unwrap();
        let current = scheduler.lease_tasks(a, 1).unwrap().pop().unwrap();
        let id = current.task_id;
        for old in [&original[0], &stolen[0]] {
            assert_eq!((old.task_id, old.attempt), (id, current.attempt));
            assert_ne!(old.assignment_id, current.assignment_id);
        }
        assert!(scheduler
            .mark_running(a, id, original[0].assignment_id)
            .is_err());
        scheduler
            .mark_running(a, id, current.assignment_id)
            .unwrap();

        for (worker, old) in [(a, &original[0]), (b, &stolen[0])] {
            assert!(scheduler
                .mark_running(worker, id, old.assignment_id)
                .is_err());
            assert!(scheduler
                .complete(worker, id, old.assignment_id, old.output_id)
                .is_err());
            assert!(scheduler
                .fail(worker, id, old.assignment_id, "stale".into())
                .is_err());
        }
        assert_eq!(scheduler.task_state(id), Some(TaskState::Running(a)));
        assert_eq!(scheduler.tasks[&id].spec.attempt, 0);
        assert!(scheduler.ready.is_empty());
        assert_eq!(scheduler.workers[&a].leased, [original[2].task_id, id]);
        assert_eq!(scheduler.workers[&b].leased, [stolen[1].task_id]);
        assert!(!scheduler.is_available(current.output_id));
        assert_eq!(scheduler.object_ref_count(input), 3);

        scheduler
            .complete(a, id, current.assignment_id, current.output_id)
            .unwrap();
        assert!(scheduler
            .complete(a, id, current.assignment_id, current.output_id)
            .is_err());
        assert!(scheduler
            .fail(a, id, current.assignment_id, "late".into())
            .is_err());
        assert_eq!(scheduler.task_state(id), Some(TaskState::Finished));
        assert_eq!(scheduler.terminal_tasks, [id]);
        assert_eq!(scheduler.object_ref_count(input), 2);
    }

    #[test]
    fn failed_task_retries_once_then_fails() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let input = ObjectId::new();
        scheduler.object_available(input);
        scheduler.retain_object(input); // Detect an extra release even after terminal failure.
        let spec = TaskSpec::new("noop", vec![input], ObjectId::new());
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();

        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, task_id);
        scheduler
            .fail(worker, task_id, assignment, "boom".to_string())
            .unwrap();
        assert!(scheduler
            .fail(worker, task_id, assignment, "boom".into())
            .is_err());
        assert_eq!(scheduler.task_state(task_id), Some(TaskState::Ready));
        assert_eq!(scheduler.tasks[&task_id].spec.attempt, 1);
        assert_eq!(scheduler.ready, [task_id]);
        assert!(scheduler.workers[&worker].leased.is_empty());
        assert_eq!(scheduler.object_ref_count(input), 2);

        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, task_id);
        scheduler
            .fail(worker, task_id, assignment, "boom again".to_string())
            .unwrap();
        assert!(scheduler
            .fail(worker, task_id, assignment, "duplicate".into())
            .is_err());
        assert!(scheduler.mark_running(worker, task_id, assignment).is_err());
        assert_eq!(scheduler.terminal_tasks, [task_id]);
        assert!(scheduler.ready.is_empty());
        assert_eq!(scheduler.object_ref_count(input), 1);
        assert_eq!(
            scheduler.task_state(task_id),
            Some(TaskState::Failed("boom again".to_string()))
        );
    }

    #[test]
    fn output_failure_reports_final_producer_error() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let output_id = ObjectId::new();
        let mut spec = TaskSpec::new("flaky", vec![], output_id);
        spec.max_retries = 0;
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();
        scheduler.lease_tasks(worker, 1).unwrap();

        let assignment = start(&mut scheduler, worker, task_id);
        scheduler
            .fail(worker, task_id, assignment, "handler crashed".to_string())
            .unwrap();

        assert_eq!(
            scheduler.output_failure(output_id),
            Some((task_id, "handler crashed".to_string()))
        );
    }

    #[test]
    fn complete_makes_output_available_for_dependent_task() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let output = ObjectId::new();
        let producer = TaskSpec::new("produce", vec![], output);
        let producer_id = producer.task_id;
        let consumer = TaskSpec::new("consume", vec![output], ObjectId::new());
        let consumer_id = consumer.task_id;
        scheduler.submit(producer).unwrap();
        scheduler.submit(consumer).unwrap();

        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, producer_id);
        scheduler
            .complete(worker, producer_id, assignment, output)
            .unwrap();

        assert_eq!(scheduler.task_state(producer_id), Some(TaskState::Finished));
        assert_eq!(scheduler.task_state(consumer_id), Some(TaskState::Ready));
    }

    #[test]
    fn cleanup_terminal_tasks_retains_newest_terminal_records() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let first_output = ObjectId::new();
        let second_output = ObjectId::new();
        let first = TaskSpec::new("first", vec![], first_output);
        let first_id = first.task_id;
        let second = TaskSpec::new("second", vec![], second_output);
        let second_id = second.task_id;
        scheduler.submit(first).unwrap();
        scheduler.submit(second).unwrap();

        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, first_id);
        scheduler
            .complete(worker, first_id, assignment, first_output)
            .unwrap();
        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, second_id);
        scheduler
            .complete(worker, second_id, assignment, second_output)
            .unwrap();

        let cleaned = scheduler.cleanup_terminal_tasks(1);

        assert_eq!(
            cleaned,
            vec![CleanedTask {
                task_id: first_id,
                output_id: Some(first_output),
            }]
        );
        assert_eq!(scheduler.task_state(first_id), None);
        assert_eq!(scheduler.task_state(second_id), Some(TaskState::Finished));
        assert_eq!(scheduler.object_record(first_output), None);
        assert_eq!(
            scheduler.object_record(second_output),
            Some(ObjectRecord {
                available: true,
                ref_count: 0,
            })
        );
    }

    #[test]
    fn cleanup_terminal_tasks_waits_for_active_dependents_before_removing_output() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let dependency = ObjectId::new();
        let producer = TaskSpec::new("producer", vec![], dependency);
        let producer_id = producer.task_id;
        let consumer_output = ObjectId::new();
        let consumer = TaskSpec::new("consumer", vec![dependency], consumer_output);
        let consumer_id = consumer.task_id;
        scheduler.submit(producer).unwrap();
        scheduler.submit(consumer).unwrap();

        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, producer_id);
        scheduler
            .complete(worker, producer_id, assignment, dependency)
            .unwrap();

        let cleaned = scheduler.cleanup_terminal_tasks(0);

        assert!(cleaned.is_empty());
        assert_eq!(scheduler.task_state(producer_id), Some(TaskState::Finished));
        assert_eq!(scheduler.task_state(consumer_id), Some(TaskState::Ready));
        assert_eq!(
            scheduler.object_record(dependency),
            Some(ObjectRecord {
                available: true,
                ref_count: 1,
            })
        );

        scheduler.lease_tasks(worker, 1).unwrap();
        let assignment = start(&mut scheduler, worker, consumer_id);
        scheduler
            .complete(worker, consumer_id, assignment, consumer_output)
            .unwrap();
        let cleaned = scheduler.cleanup_terminal_tasks(0);

        assert_eq!(
            cleaned,
            vec![
                CleanedTask {
                    task_id: producer_id,
                    output_id: Some(dependency),
                },
                CleanedTask {
                    task_id: consumer_id,
                    output_id: Some(consumer_output),
                },
            ]
        );
        assert_eq!(scheduler.task_state(producer_id), None);
        assert_eq!(scheduler.task_state(consumer_id), None);
        assert_eq!(scheduler.object_record(dependency), None);
        assert_eq!(scheduler.object_record(consumer_output), None);
    }

    #[test]
    fn heartbeat_expiry_retries_task_once() {
        let mut scheduler = Scheduler::new(Duration::from_millis(1));
        let worker = WorkerId::new();
        let replacement = WorkerId::new();
        scheduler.register_worker(worker, 1);
        scheduler.register_worker(replacement, 1);
        let spec = TaskSpec::new("noop", vec![], ObjectId::new());
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();
        scheduler.lease_tasks(worker, 1).unwrap();
        scheduler.force_worker_last_heartbeat(worker, Instant::now() - Duration::from_secs(1));

        let expiries = scheduler.expire_workers();
        let retried = scheduler.lease_tasks(replacement, 1).unwrap();

        assert_eq!(
            expiries,
            vec![WorkerExpiry {
                worker_id: worker,
                released_actors: vec![],
                retried_tasks: vec![task_id],
                failed_tasks: vec![],
            }]
        );
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].task_id, task_id);
        assert_eq!(retried[0].attempt, 1);
    }

    #[test]
    fn removing_worker_retries_tasks_and_releases_affinity() {
        let mut scheduler = Scheduler::default();
        let owner = WorkerId::new();
        let replacement = WorkerId::new();
        scheduler.register_worker(owner, 1);
        scheduler.register_worker(replacement, 1);
        let mut spec = TaskSpec::new("actor_method", vec![], ObjectId::new());
        spec.target_worker = Some(owner);
        spec.max_retries = 1;
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();
        scheduler.lease_tasks(owner, 1).unwrap();

        let expiry = scheduler
            .remove_worker(owner, "worker unregistered".to_string())
            .unwrap();
        let retried = scheduler.lease_tasks(replacement, 1).unwrap();

        assert_eq!(expiry.retried_tasks, vec![task_id]);
        assert!(expiry.failed_tasks.is_empty());
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].task_id, task_id);
        assert_eq!(retried[0].target_worker, None);
    }

    #[test]
    fn removing_worker_releases_affinity_for_queued_tasks() {
        let mut scheduler = Scheduler::default();
        let owner = WorkerId::new();
        let replacement = WorkerId::new();
        scheduler.register_worker(owner, 1);
        scheduler.register_worker(replacement, 1);
        let mut spec = TaskSpec::new("actor_method", vec![], ObjectId::new());
        spec.target_worker = Some(owner);
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();

        scheduler
            .remove_worker(owner, "worker unregistered".to_string())
            .unwrap();
        let leased = scheduler.lease_tasks(replacement, 1).unwrap();

        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].task_id, task_id);
        assert_eq!(leased[0].target_worker, None);
    }

    #[test]
    fn fail_tasks_removes_ready_and_leased_tasks_from_scheduling() {
        let mut scheduler = Scheduler::default();
        let worker = WorkerId::new();
        let replacement = WorkerId::new();
        scheduler.register_worker(worker, 1);
        scheduler.register_worker(replacement, 1);

        let ready = TaskSpec::new("ready", vec![], ObjectId::new());
        let ready_id = ready.task_id;
        scheduler.submit(ready).unwrap();

        let leased = TaskSpec::new("leased", vec![], ObjectId::new());
        let leased_id = leased.task_id;
        scheduler.submit(leased).unwrap();
        scheduler.lease_tasks(worker, 1).unwrap();

        let failed = scheduler.fail_tasks(&[ready_id, leased_id], "actor failed".to_string());
        let replacement_tasks = scheduler.lease_tasks(replacement, 2).unwrap();

        assert_eq!(failed, vec![ready_id, leased_id]);
        assert_eq!(
            scheduler.task_state(ready_id),
            Some(TaskState::Failed("actor failed".to_string()))
        );
        assert_eq!(
            scheduler.task_state(leased_id),
            Some(TaskState::Failed("actor failed".to_string()))
        );
        assert!(replacement_tasks.is_empty());
    }

    #[test]
    fn heartbeat_expiry_reports_task_when_retries_are_exhausted() {
        let mut scheduler = Scheduler::new(Duration::from_millis(1));
        let worker = WorkerId::new();
        scheduler.register_worker(worker, 1);
        let mut spec = TaskSpec::new("noop", vec![], ObjectId::new());
        spec.max_retries = 0;
        let task_id = spec.task_id;
        scheduler.submit(spec).unwrap();
        scheduler.lease_tasks(worker, 1).unwrap();
        start(&mut scheduler, worker, task_id);
        scheduler.force_worker_last_heartbeat(worker, Instant::now() - Duration::from_secs(1));

        let expiries = scheduler.expire_workers();

        assert_eq!(
            expiries,
            vec![WorkerExpiry {
                worker_id: worker,
                released_actors: vec![],
                retried_tasks: vec![],
                failed_tasks: vec![task_id],
            }]
        );
        assert_eq!(
            scheduler.task_state(task_id),
            Some(TaskState::Failed("worker heartbeat expired".to_string()))
        );
    }

    #[test]
    fn expire_workers_returns_empty_report_when_workers_are_healthy() {
        let mut scheduler = Scheduler::new(Duration::from_secs(10));
        scheduler.register_worker(WorkerId::new(), 1);

        assert!(scheduler.expire_workers().is_empty());
    }
}
