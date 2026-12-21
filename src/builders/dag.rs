//! DAG registration.
//!
//! Experimental: this module may change or be removed in a future release.
//!
//! [`DurableContext::dag`] runs a directed acyclic graph of tasks as a child
//! context with subtype `Dag`. This module holds the registration API: the
//! [`DagBuilder`] entry point, the [`DagContext`] task methods, the task
//! builders and handles, and the registration errors.
//!
//! No task runs yet. After registration and validation, the DAG fails with an
//! internal "not implemented" error. A later task adds the scheduler.
//!
//! ```compile_fail
//! // `dag` is not exported from the crate entry point yet.
//! use aws_durable_execution_sdk::dag::DagContext;
//! ```
//!
//! ```compile_fail
//! // The internal registration path is not public.
//! use aws_durable_execution_sdk::builders::dag::task;
//! ```
//!
//! ```compile_fail
//! // The internal start type is not public.
//! use aws_durable_execution_sdk::builders::dag::TaskStart;
//! ```

#![expect(
    unreachable_pub,
    reason = "the DAG API becomes public in the DAG export task"
)]
#![cfg_attr(
    not(all(test, feature = "test-util")),
    expect(
        dead_code,
        reason = "DAG tests run only with test-util until the export task"
    )
)]

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::coordinator::InvocationCoordinator;
use crate::engine::OperationId;
use crate::error::{DagError, OperationError, OperationErrorKind};
use crate::serdes::{Serdes, SerdesContext};
use crate::{BoxError, DurableContext, DurableFuture, OperationSubType, StepContext};

/// The separator between a DAG ID and a task name in a logical task ID.
pub(crate) const TASK_ID_SEPARATOR: &str = "-DAG_NODE_T_";
/// The substring a task name must not contain.
const FORBIDDEN_TASK_NAME_SUBSTRING: &str = "DAG_NODE_T_";

/// Distinguishes handles of one DAG registration from handles of another.
static NEXT_DAG_TOKEN: AtomicU64 = AtomicU64::new(1);

/// A trigger rule for a DAG task.
///
/// Only [`TriggerRule::AllSuccess`] is accepted in this release. Any other
/// rule fails registration with
/// [`OperationErrorKind::DagInvalidTriggerRule`].
///
/// Experimental: this enum may change or be removed in a future release.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TriggerRule {
    /// Every upstream task succeeded. An empty upstream set runs.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    AllSuccess,
    /// Every upstream task failed, and at least one upstream exists.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    AllFailed,
    /// Every upstream task is terminal.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    AllDone,
    /// At least one upstream task succeeded.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    AnySuccess,
    /// At least one upstream task failed.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    AnyFailed,
    /// No upstream task failed.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    NoneFailed,
}

impl TriggerRule {
    /// [`TriggerRule::AllSuccess`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const ALL_SUCCESS: Self = Self::AllSuccess;
    /// [`TriggerRule::AllFailed`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const ALL_FAILED: Self = Self::AllFailed;
    /// [`TriggerRule::AllDone`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const ALL_DONE: Self = Self::AllDone;
    /// [`TriggerRule::AnySuccess`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const ANY_SUCCESS: Self = Self::AnySuccess;
    /// [`TriggerRule::AnyFailed`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const ANY_FAILED: Self = Self::AnyFailed;
    /// [`TriggerRule::NoneFailed`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const NONE_FAILED: Self = Self::NoneFailed;

    /// The specification's spelling.
    fn as_spec_str(self) -> &'static str {
        match self {
            Self::AllSuccess => "ALL_SUCCESS",
            Self::AllFailed => "ALL_FAILED",
            Self::AllDone => "ALL_DONE",
            Self::AnySuccess => "ANY_SUCCESS",
            Self::AnyFailed => "ANY_FAILED",
            Self::NoneFailed => "NONE_FAILED",
        }
    }
}

/// Why a DAG task was skipped.
///
/// Experimental: this enum may change or be removed in a future release.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SkipReason {
    /// The task's trigger rule was not met.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    TriggerRule,
    /// The task's `run_if` predicate returned false.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    RunIfPredicate,
}

impl SkipReason {
    /// [`SkipReason::TriggerRule`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const TRIGGER_RULE: Self = Self::TriggerRule;
    /// [`SkipReason::RunIfPredicate`].
    ///
    /// Experimental: this constant may change or be removed in a future release.
    pub const RUN_IF_PREDICATE: Self = Self::RunIfPredicate;
}

/// An error reading a resolved dependency in a DAG task callback.
///
/// Experimental: this enum may change or be removed in a future release.
#[derive(Debug)]
#[non_exhaustive]
pub enum DepsError {
    /// The dependency task failed.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    TaskFailed {
        /// The dependency task's name.
        task: String,
        /// The dependency's failure message.
        source: BoxError,
    },
    /// The dependency task was skipped.
    ///
    /// Experimental: this variant may change or be removed in a future release.
    TaskSkipped {
        /// The dependency task's name.
        task: String,
        /// Why the dependency was skipped.
        reason: SkipReason,
    },
}

impl fmt::Display for DepsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TaskFailed { task, .. } => write!(f, "dependency task {task:?} failed"),
            Self::TaskSkipped { task, reason } => {
                write!(f, "dependency task {task:?} was skipped ({reason:?})")
            }
        }
    }
}

impl std::error::Error for DepsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::TaskFailed { source, .. } => Some(&**source),
            Self::TaskSkipped { .. } => None,
        }
    }
}

/// The resolved values of a DAG task's data dependencies.
///
/// A task callback receives this as its first argument, also when it has no
/// data dependencies. [`Deps::get`] returns a clone of a successful
/// dependency's result and an error for a failed or skipped dependency.
///
/// Experimental: this struct may change or be removed in a future release.
#[derive(Clone, Default)]
pub struct Deps {
    values: HashMap<String, DepsValue>,
}

#[derive(Clone)]
enum DepsValue {
    Succeeded(Arc<dyn Any + Send + Sync>),
    Failed(String),
    Skipped(SkipReason),
}

impl fmt::Debug for Deps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Deps")
            .field("tasks", &self.values.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Deps {
    /// Returns a clone of `handle`'s result.
    ///
    /// Returns [`DepsError::TaskFailed`] when the dependency failed and
    /// [`DepsError::TaskSkipped`] when it was skipped.
    ///
    /// Experimental: this method may change or be removed in a future release.
    ///
    /// # Errors
    ///
    /// Returns [`DepsError::TaskFailed`] when the dependency failed or has no
    /// result, and [`DepsError::TaskSkipped`] when it was skipped.
    pub fn get<T: Clone + 'static>(&self, handle: &TaskHandle<T>) -> Result<T, DepsError> {
        match self.values.get(handle.task_id()) {
            Some(DepsValue::Succeeded(value)) => {
                value
                    .downcast_ref::<T>()
                    .cloned()
                    .ok_or_else(|| DepsError::TaskFailed {
                        task: handle.name().to_owned(),
                        source: "dependency result has an unexpected type".into(),
                    })
            }
            Some(DepsValue::Failed(message)) => Err(DepsError::TaskFailed {
                task: handle.name().to_owned(),
                source: message.clone().into(),
            }),
            Some(DepsValue::Skipped(reason)) => Err(DepsError::TaskSkipped {
                task: handle.name().to_owned(),
                reason: *reason,
            }),
            None => Err(DepsError::TaskFailed {
                task: handle.name().to_owned(),
                source: "dependency has no result".into(),
            }),
        }
    }

    /// Records a successful dependency value (internal).
    #[cfg_attr(
        not(all(test, feature = "test-util")),
        expect(
            dead_code,
            reason = "the DAG scheduler records dependency values in a later task"
        )
    )]
    pub(crate) fn insert<T>(&mut self, task_id: String, value: T)
    where
        T: Send + Sync + 'static,
    {
        self.values
            .insert(task_id, DepsValue::Succeeded(Arc::new(value)));
    }

    /// Records a failed dependency (internal).
    #[cfg_attr(
        not(all(test, feature = "test-util")),
        expect(
            dead_code,
            reason = "the DAG scheduler records dependency failures in a later task"
        )
    )]
    pub(crate) fn insert_failure(&mut self, task_id: String, message: String) {
        self.values.insert(task_id, DepsValue::Failed(message));
    }

    /// Records a skipped dependency (internal).
    #[cfg_attr(
        not(all(test, feature = "test-util")),
        expect(
            dead_code,
            reason = "the DAG scheduler records dependency skips in a later task"
        )
    )]
    pub(crate) fn insert_skipped(&mut self, task_id: String, reason: SkipReason) {
        self.values.insert(task_id, DepsValue::Skipped(reason));
    }
}

/// An object-safe reference to a registered task.
///
/// The [`StepTaskBuilder`] and [`TaskHandle`] types implement this trait, so
/// `deps(&[&a, &b])` and `after(&[&a, &b])` accept either. These methods are
/// hidden implementation details.
///
/// The trait is sealed: only the SDK's task builders and handles implement it.
///
/// Experimental: this trait may change or be removed in a future release.
pub trait AnyTaskHandle: sealed::Sealed {
    /// The registration this task belongs to.
    #[doc(hidden)]
    fn __dag_token(&self) -> u64;
    /// The task's index in its registration.
    #[doc(hidden)]
    fn __task_index(&self) -> usize;
    /// The task's name.
    #[doc(hidden)]
    fn __task_name(&self) -> &str;
    /// The task's logical ID.
    #[doc(hidden)]
    fn __task_id(&self) -> &str;
}

/// The private supertrait that seals [`AnyTaskHandle`].
mod sealed {
    /// Implemented only by the SDK's task builders and handles.
    pub trait Sealed {}
}

/// A type-erased task reference used for dependency validation.
#[derive(Debug, Clone)]
pub(crate) struct TaskHandleRef {
    token: u64,
    index: usize,
    name: String,
    #[expect(
        dead_code,
        reason = "the DAG scheduler uses the logical task ID in a later task"
    )]
    task_id: String,
}

impl TaskHandleRef {
    fn of(handle: &dyn AnyTaskHandle) -> Self {
        Self {
            token: handle.__dag_token(),
            index: handle.__task_index(),
            name: handle.__task_name().to_owned(),
            task_id: handle.__task_id().to_owned(),
        }
    }
}

/// A handle to a registered DAG task.
///
/// The handle identifies the task for dependency wiring and typed result
/// access. It does not expose the task's execution.
///
/// Experimental: this struct may change or be removed in a future release.
#[must_use = "a task handle is only useful as a dependency or a result accessor"]
pub struct TaskHandle<T> {
    state: Arc<Mutex<DagState>>,
    token: u64,
    index: usize,
    name: String,
    task_id: String,
    _marker: PhantomData<fn() -> T>,
}

impl<T> Clone for TaskHandle<T> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            token: self.token,
            index: self.index,
            name: self.name.clone(),
            task_id: self.task_id.clone(),
            _marker: PhantomData,
        }
    }
}

impl<T> fmt::Debug for TaskHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskHandle")
            .field("name", &self.name)
            .field("task_id", &self.task_id)
            .finish_non_exhaustive()
    }
}

impl<T> sealed::Sealed for TaskHandle<T> {}

impl<T> AnyTaskHandle for TaskHandle<T> {
    fn __dag_token(&self) -> u64 {
        self.token
    }

    fn __task_index(&self) -> usize {
        self.index
    }

    fn __task_name(&self) -> &str {
        &self.name
    }

    fn __task_id(&self) -> &str {
        &self.task_id
    }
}

impl<T> TaskHandle<T> {
    /// The task name.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The logical task ID: `{dagId}-DAG_NODE_T_{name}`.
    ///
    /// The SDK hashes this ID before it writes it to history.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    /// Adds ordering dependencies.
    ///
    /// Ordering dependencies participate in the trigger rule but do not add
    /// values to resolved [`Deps`]. After registration closes, the task stays
    /// unchanged and the registration records
    /// [`OperationErrorKind::DagRegistrationClosed`].
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn after(self, deps: &[&dyn AnyTaskHandle]) -> Self {
        self.add_ordering_deps(deps);
        self
    }

    /// Sets the trigger rule for this task, replacing any earlier rule.
    ///
    /// After registration closes, the task stays unchanged and the
    /// registration records [`OperationErrorKind::DagRegistrationClosed`].
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn trigger_rule(self, rule: TriggerRule) -> Self {
        self.set_trigger_rule_ref(rule);
        self
    }

    fn add_data_deps(&self, deps: &[&dyn AnyTaskHandle]) {
        let refs: Vec<TaskHandleRef> = deps.iter().map(|d| TaskHandleRef::of(*d)).collect();
        self.add_data_dep_refs(&refs);
    }

    fn add_data_dep_refs(&self, refs: &[TaskHandleRef]) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            record_late_registration(&mut state, &self.name);
            return;
        }
        for dep in refs {
            if !self.is_known_task(&state, dep) {
                record_failure(
                    &mut state,
                    DagFailure::ForeignDependency {
                        task: self.name.clone(),
                        dependency: dep.name.clone(),
                    },
                );
                continue;
            }
            if let Some(entry) = state.tasks.get_mut(self.index) {
                entry.data_deps.push(dep.clone());
            }
        }
    }

    fn add_ordering_deps(&self, deps: &[&dyn AnyTaskHandle]) {
        let refs: Vec<TaskHandleRef> = deps.iter().map(|d| TaskHandleRef::of(*d)).collect();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            record_late_registration(&mut state, &self.name);
            return;
        }
        for dep in &refs {
            if !self.is_known_task(&state, dep) {
                record_failure(
                    &mut state,
                    DagFailure::ForeignDependency {
                        task: self.name.clone(),
                        dependency: dep.name.clone(),
                    },
                );
                continue;
            }
            if let Some(entry) = state.tasks.get_mut(self.index) {
                entry.ordering_deps.push(dep.clone());
            }
        }
    }

    fn set_trigger_rule_ref(&self, rule: TriggerRule) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            record_late_registration(&mut state, &self.name);
            return;
        }
        if let Some(entry) = state.tasks.get_mut(self.index) {
            entry.trigger_rule = Some(rule);
        }
    }

    fn set_run_if(&self, run_if: RunIf) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            record_late_registration(&mut state, &self.name);
            return;
        }
        if let Some(entry) = state.tasks.get_mut(self.index) {
            entry.run_if = Some(run_if);
        }
    }

    fn is_known_task(&self, state: &DagState, dep: &TaskHandleRef) -> bool {
        dep.token == self.token && dep.index < state.tasks.len()
    }
}

/// The registration-time configuration of one task.
#[derive(Default)]
pub(crate) struct TaskConfig {
    /// Ordering dependencies added with `.after(...)`.
    pub(crate) ordering_deps: Vec<TaskHandleRef>,
    /// The task's trigger rule, when the caller set one.
    pub(crate) trigger_rule: Option<TriggerRule>,
    /// The task's `run_if` predicate, when the caller set one.
    pub(crate) run_if: Option<RunIf>,
}

/// The result of a task's native operation, type-erased for the scheduler.
pub(crate) type TaskValue = Box<dyn Any + Send>;

/// The future a task's `start` returns.
pub(crate) type TaskFuture =
    Pin<Box<dyn Future<Output = Result<TaskValue, OperationError>> + Send>>;

/// The inputs a task's `start` needs at execution time.
pub(crate) struct TaskStartContext {
    /// The DAG child context.
    pub(crate) ctx: DurableContext,
    /// The task's logical ID.
    pub(crate) task_id: String,
    /// The task's name.
    pub(crate) name: String,
    /// The resolved dependency values.
    pub(crate) deps: Deps,
}

/// Runs a task's native operation under its explicit ID.
///
/// Internal: the scheduler calls this at task execution time.
/// The scheduler is not implemented yet, so nothing calls it yet.
pub(crate) struct TaskStart {
    run: Box<dyn FnOnce(TaskStartContext) -> TaskFuture + Send>,
}

impl TaskStart {
    pub(crate) fn new(run: impl FnOnce(TaskStartContext) -> TaskFuture + Send + 'static) -> Self {
        Self { run: Box::new(run) }
    }

    /// Runs the task (internal).
    #[cfg_attr(
        not(all(test, feature = "test-util")),
        expect(
            dead_code,
            reason = "the DAG scheduler runs registered tasks in a later task"
        )
    )]
    pub(crate) fn run(self, context: TaskStartContext) -> TaskFuture {
        (self.run)(context)
    }
}

/// A `run_if` predicate.
pub(crate) type RunIf = Arc<dyn Fn(&Deps) -> bool + Send + Sync + 'static>;

struct TaskEntry {
    name: String,
    #[expect(
        dead_code,
        reason = "the DAG scheduler uses the logical task ID in a later task"
    )]
    task_id: String,
    data_deps: Vec<TaskHandleRef>,
    ordering_deps: Vec<TaskHandleRef>,
    trigger_rule: Option<TriggerRule>,
    run_if: Option<RunIf>,
    #[cfg_attr(
        not(all(test, feature = "test-util")),
        expect(
            dead_code,
            reason = "the DAG scheduler calls start to run the task in a later task"
        )
    )]
    start: TaskStart,
}

#[derive(Default)]
struct DagState {
    closed: bool,
    /// Set once the registration phase has ended and no scheduler reads
    /// `failure` any more.
    finished: bool,
    tasks: Vec<TaskEntry>,
    by_name: HashMap<String, usize>,
    failure: Option<DagFailure>,
    /// The invocation's fatal-error sink. A late mutation after
    /// `finished` uses it because no scheduler reads `failure` then.
    coordinator: Option<Arc<InvocationCoordinator>>,
}

#[derive(Debug, Clone)]
enum DagFailure {
    InvalidTaskName { name: String },
    DuplicateTask { name: String },
    ForeignDependency { task: String, dependency: String },
    Cycle,
    RegistrationClosed { task: String },
    UnsupportedTriggerRule { task: String, rule: TriggerRule },
}

impl DagFailure {
    fn message(&self) -> String {
        match self {
            Self::InvalidTaskName { name } => format!(
                "invalid task name {name:?}: names must be 1 to 100 characters from A-Z, a-z, \
                 0-9 and underscore, and must not contain {FORBIDDEN_TASK_NAME_SUBSTRING:?}"
            ),
            Self::DuplicateTask { name } => format!("duplicate task name {name:?}"),
            Self::ForeignDependency { task, dependency } => {
                format!("task {task:?} depends on {dependency:?}, which is not a task of this DAG")
            }
            Self::Cycle => "the task dependency graph contains a cycle".to_owned(),
            Self::RegistrationClosed { task } => format!(
                "task {task:?} was registered after DAG registration closed; call task methods \
                 during register"
            ),
            Self::UnsupportedTriggerRule { task, rule } => format!(
                "task {task:?} uses trigger rule {}, but only ALL_SUCCESS is supported",
                rule.as_spec_str()
            ),
        }
    }

    fn operation_error(&self) -> OperationError {
        let detail = DagError::new(self.message());
        let kind = match self {
            Self::InvalidTaskName { .. } => OperationErrorKind::DagInvalidTaskName(detail),
            Self::DuplicateTask { .. } => OperationErrorKind::DagDuplicateTask(detail),
            Self::ForeignDependency { .. } => OperationErrorKind::DagForeignDependency(detail),
            Self::Cycle => OperationErrorKind::DagCycle(detail),
            Self::RegistrationClosed { .. } => OperationErrorKind::DagRegistrationClosed(detail),
            Self::UnsupportedTriggerRule { .. } => {
                OperationErrorKind::DagInvalidTriggerRule(detail)
            }
        };
        OperationError::from_kind(kind)
    }
}

fn record_failure(state: &mut DagState, failure: DagFailure) {
    if state.failure.is_none() {
        state.failure = Some(failure);
    }
}

/// Records a mutation that arrived after registration closed.
///
/// While the scheduler still runs, it reads `failure` and fails the DAG.
/// After the DAG has ended, no reader is left, so the execution fails at
/// once with the same error type.
fn record_late_registration(state: &mut DagState, task: &str) {
    let failure = DagFailure::RegistrationClosed {
        task: task.to_owned(),
    };
    record_failure(state, failure.clone());
    if state.finished
        && let Some(coordinator) = &state.coordinator
    {
        let message = failure.message();
        let kind = OperationErrorKind::DagRegistrationClosed(DagError::new(message.clone()));
        coordinator.record_fatal(kind.wire_type_name().to_owned(), message);
    }
}

/// Validates a task name against spec 4.1.
fn validate_task_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !name.contains(FORBIDDEN_TASK_NAME_SUBSTRING)
}

/// The internal registration path: `task(name, deps, config, start)`.
///
/// This is not public and not documented in the public API. It validates the
/// name, records the task, and returns its handle. `start` runs the native
/// operation under the task ID through the explicit-ID path.
pub(crate) fn task<T>(
    d: &DagContext,
    name: String,
    deps: Vec<TaskHandleRef>,
    config: TaskConfig,
    start: TaskStart,
) -> TaskHandle<T> {
    let mut state = d.state.lock().unwrap_or_else(PoisonError::into_inner);
    if state.closed {
        record_late_registration(&mut state, &name);
        return TaskHandle {
            state: Arc::clone(&d.state),
            token: d.token,
            index: usize::MAX,
            name,
            task_id: String::new(),
            _marker: PhantomData,
        };
    }

    let index = state.tasks.len();
    let task_id = format!("{}{}{name}", d.dag_id, TASK_ID_SEPARATOR);
    if !validate_task_name(&name) {
        record_failure(
            &mut state,
            DagFailure::InvalidTaskName { name: name.clone() },
        );
    } else if state.by_name.contains_key(&name) {
        record_failure(&mut state, DagFailure::DuplicateTask { name: name.clone() });
    } else {
        state.by_name.insert(name.clone(), index);
    }

    let handle = TaskHandle {
        state: Arc::clone(&d.state),
        token: d.token,
        index,
        name: name.clone(),
        task_id: task_id.clone(),
        _marker: PhantomData,
    };

    let TaskConfig {
        ordering_deps,
        trigger_rule,
        run_if,
    } = config;
    let mut entry = TaskEntry {
        name: name.clone(),
        task_id,
        data_deps: Vec::new(),
        ordering_deps: Vec::new(),
        trigger_rule,
        run_if,
        start,
    };
    for dep in deps {
        if dep.token == d.token && dep.index < state.tasks.len() {
            entry.data_deps.push(dep);
        } else {
            record_failure(
                &mut state,
                DagFailure::ForeignDependency {
                    task: name.clone(),
                    dependency: dep.name,
                },
            );
        }
    }
    for dep in ordering_deps {
        if dep.token == d.token && dep.index < state.tasks.len() {
            entry.ordering_deps.push(dep);
        } else {
            record_failure(
                &mut state,
                DagFailure::ForeignDependency {
                    task: name.clone(),
                    dependency: dep.name,
                },
            );
        }
    }
    state.tasks.push(entry);
    handle
}

/// Returns whether `state` has a dependency cycle.
fn has_cycle(state: &DagState) -> bool {
    let count = state.tasks.len();
    let mut indegree = vec![0_usize; count];
    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); count];
    for (index, entry) in state.tasks.iter().enumerate() {
        for dep in entry.data_deps.iter().chain(&entry.ordering_deps) {
            if dep.index < count {
                if let Some(neighbors) = adjacency.get_mut(dep.index) {
                    neighbors.push(index);
                }
                if let Some(degree) = indegree.get_mut(index) {
                    *degree += 1;
                }
            }
        }
    }
    let mut ready: Vec<usize> = indegree
        .iter()
        .enumerate()
        .filter_map(|(index, degree)| (*degree == 0).then_some(index))
        .collect();
    let mut visited = 0_usize;
    while let Some(index) = ready.pop() {
        visited += 1;
        if let Some(neighbors) = adjacency.get(index) {
            for neighbor in neighbors {
                if let Some(degree) = indegree.get_mut(*neighbor) {
                    *degree -= 1;
                    if *degree == 0 {
                        ready.push(*neighbor);
                    }
                }
            }
        }
    }
    visited != count
}

/// The configuration a [`DagBuilder`] passes to the DAG context.
#[derive(Clone, Copy)]
struct DagRunConfig {
    max_concurrency: usize,
    default_trigger_rule: TriggerRule,
    nesting: crate::builders::map_parallel::NestingMode,
}

/// The result of a DAG.
///
/// The scheduler and the per-task accessors arrive in a later task. This type
/// exists now so [`DurableContext::dag`] has its final result type.
///
/// Experimental: this struct may change or be removed in a future release.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DagResult {
    _private: (),
}

#[cfg(test)]
type TestAfterClose = Box<dyn FnOnce(&DagContext) + Send>;

/// The DAG context passed to the `register` callback.
///
/// Call task methods such as [`DagContext::step`] during registration. A
/// clone of this context shares the registration state. A clone used after
/// `register` returns records a
/// [`OperationErrorKind::DagRegistrationClosed`] failure for the scheduler.
/// After the DAG has ended, the same call fails the execution with that
/// error type, because no scheduler is left to read the record.
///
/// Inside `register` and inside a task, use only this context and the context
/// the task receives. An operation on an outer context fails the execution
/// with a context usage error.
///
/// Experimental: this struct may change or be removed in a future release.
pub struct DagContext {
    state: Arc<Mutex<DagState>>,
    token: u64,
    dag_id: String,
    ctx: DurableContext,
    max_concurrency: usize,
    default_trigger_rule: TriggerRule,
    nesting: crate::builders::map_parallel::NestingMode,
    #[cfg(test)]
    test_after_close: Option<TestAfterClose>,
}

impl Clone for DagContext {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            token: self.token,
            dag_id: self.dag_id.clone(),
            ctx: self.ctx.clone(),
            max_concurrency: self.max_concurrency,
            default_trigger_rule: self.default_trigger_rule,
            nesting: self.nesting,
            #[cfg(test)]
            test_after_close: None,
        }
    }
}

impl fmt::Debug for DagContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DagContext")
            .field("dag_id", &self.dag_id)
            .finish_non_exhaustive()
    }
}

impl DagContext {
    fn new(ctx: DurableContext, config: DagRunConfig) -> Self {
        let dag_id = ctx.prefix().to_owned();
        let coordinator = Arc::clone(ctx.coordinator());
        Self {
            state: Arc::new(Mutex::new(DagState {
                coordinator: Some(coordinator),
                ..DagState::default()
            })),
            token: NEXT_DAG_TOKEN.fetch_add(1, Ordering::Relaxed),
            dag_id,
            ctx,
            max_concurrency: config.max_concurrency,
            default_trigger_rule: config.default_trigger_rule,
            nesting: config.nesting,
            #[cfg(test)]
            test_after_close: None,
        }
    }

    /// Registers a step task.
    ///
    /// The returned builder needs [`.name(...)`](StepTaskBuilder::name).
    /// Chain [`.deps(...)`](StepTaskBuilder::deps),
    /// [`.after(...)`](StepTaskBuilder::after),
    /// [`.trigger_rule(...)`](StepTaskBuilder::trigger_rule) and
    /// [`.run_if(...)`](StepTaskBuilder::run_if) on it.
    ///
    /// The callback receives resolved deps first, also when the task has no
    /// data dependencies.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn step<O, F, Fut>(&self, f: F) -> StepTaskBuilder<O, F, Fut>
    where
        O: Send + 'static,
        F: FnOnce(Deps, StepContext) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    {
        let handle = TaskHandle {
            state: Arc::clone(&self.state),
            token: self.token,
            index: usize::MAX,
            name: String::new(),
            task_id: String::new(),
            _marker: PhantomData,
        };
        StepTaskBuilder {
            dag: self.clone(),
            handle,
            name: String::new(),
            deps: Vec::new(),
            after: Vec::new(),
            trigger_rule: None,
            run_if: None,
            closure: f,
            config: Arc::new(Mutex::new(StepTaskConfig::default())),
            serdes: Arc::new(crate::JsonSerdes),
            _marker: PhantomData,
        }
    }

    /// Runs `register`, closes the registration, validates it, and returns
    /// the not-implemented error when validation passes.
    fn run_registration<F>(&mut self, register: F) -> Result<DagResult, BoxError>
    where
        F: FnOnce(&mut DagContext) + Send + 'static,
    {
        register(self);
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
        }
        #[cfg(test)]
        if let Some(hook) = self.test_after_close.take() {
            hook(self);
        }
        let (failure, tasks, by_name) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.validate_locked(&mut state);
            let failure = state.failure.take();
            state.finished = true;
            // A callback can capture a handle, which keeps this state
            // alive. Move the stored starts out so that cycle ends here.
            (
                failure,
                std::mem::take(&mut state.tasks),
                std::mem::take(&mut state.by_name),
            )
        };
        // Drop the starts after the lock is released: a captured value's
        // destructor can call a handle method, which takes the lock.
        drop(tasks);
        drop(by_name);
        if let Some(failure) = failure {
            return Err(Box::new(failure.operation_error()));
        }
        Err(Box::new(DagNotImplemented))
    }

    fn validate_locked(&self, state: &mut DagState) {
        if state.failure.is_none() {
            for entry in &state.tasks {
                let rule = entry.trigger_rule.unwrap_or(self.default_trigger_rule);
                if rule != TriggerRule::AllSuccess {
                    state.failure = Some(DagFailure::UnsupportedTriggerRule {
                        task: entry.name.clone(),
                        rule,
                    });
                    break;
                }
            }
        }
        if state.failure.is_none() && has_cycle(state) {
            state.failure = Some(DagFailure::Cycle);
        }
    }

    /// A test-only context with a chosen logical DAG ID.
    #[cfg(test)]
    fn test_context(dag_id: &str) -> Self {
        let ctx = DurableContext::test_context();
        let coordinator = Arc::clone(ctx.coordinator());
        Self {
            state: Arc::new(Mutex::new(DagState {
                coordinator: Some(coordinator),
                ..DagState::default()
            })),
            token: NEXT_DAG_TOKEN.fetch_add(1, Ordering::Relaxed),
            dag_id: dag_id.to_owned(),
            ctx,
            max_concurrency: 40,
            default_trigger_rule: TriggerRule::AllSuccess,
            nesting: crate::builders::map_parallel::NestingMode::Normal,
            #[cfg(test)]
            test_after_close: None,
        }
    }
}

/// The builder returned by [`DurableContext::dag`].
///
/// The `.name(...)` method is required. Only a named builder implements
/// [`IntoFuture`], so an unnamed DAG cannot run.
///
/// Experimental: this struct may change or be removed in a future release.
#[must_use = "builders do nothing unless awaited"]
pub struct DagBuilder<const NAMED: bool = false> {
    ctx: DurableContext,
    op_id: OperationId,
    name: String,
    register: Box<dyn FnOnce(&mut DagContext) + Send>,
    max_concurrency: usize,
    default_trigger_rule: TriggerRule,
    nesting: crate::builders::map_parallel::NestingMode,
}

impl<const NAMED: bool> fmt::Debug for DagBuilder<NAMED> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DagBuilder")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<const NAMED: bool> DagBuilder<NAMED> {
    /// Sets the DAG name. The child context records this name.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn name(self, name: impl Into<String>) -> DagBuilder<true> {
        DagBuilder {
            ctx: self.ctx,
            op_id: self.op_id,
            name: name.into(),
            register: self.register,
            max_concurrency: self.max_concurrency,
            default_trigger_rule: self.default_trigger_rule,
            nesting: self.nesting,
        }
    }

    /// Sets the maximum number of task operations that may run at once.
    ///
    /// The default is 40. No task runs yet, so the value is stored for the
    /// scheduler. A value of 0 is invalid.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency;
        self
    }

    /// Sets the trigger rule for tasks that do not set one.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn default_trigger_rule(mut self, rule: TriggerRule) -> Self {
        self.default_trigger_rule = rule;
        self
    }

    /// Sets the default nesting of map and parallel tasks.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn nesting(mut self, mode: crate::builders::map_parallel::NestingMode) -> Self {
        self.nesting = mode;
        self
    }
}

impl IntoFuture for DagBuilder<true> {
    type Output = Result<DagResult, OperationError>;
    type IntoFuture = DurableFuture<DagResult>;

    fn into_future(self) -> Self::IntoFuture {
        let Self {
            ctx,
            op_id,
            name,
            register,
            max_concurrency,
            default_trigger_rule,
            nesting,
        } = self;
        let config = DagRunConfig {
            max_concurrency,
            default_trigger_rule,
            nesting,
        };
        let child = ctx
            .run_in_child_context_at(op_id, move |child_ctx| async move {
                let mut dag_ctx = DagContext::new(child_ctx, config);
                dag_ctx.run_registration(register)
            })
            .name(name)
            .sub_type(OperationSubType::DAG);
        child
            .future()
            .map_output(|result| result.map_err(dag_error_from_child))
    }
}

impl DurableContext {
    /// Runs a directed acyclic graph of tasks as a child context.
    ///
    /// `register` receives the DAG context. Call task methods on it, such as
    /// [`DagContext::step`]. The returned builder needs
    /// [`.name(...)`](DagBuilder::name) before it can be awaited. The DAG
    /// container records subtype `Dag` and the supplied name.
    ///
    /// Inside `register` and inside a task, use only this context and the
    /// context the task receives. An operation on an outer context fails the
    /// execution with a context usage error.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub(crate) fn dag<F>(&self, register: F) -> DagBuilder<false>
    where
        F: FnOnce(&mut DagContext) + Send + 'static,
    {
        let op_id = self.claim_operation_id("dag");
        DagBuilder {
            ctx: self.clone(),
            op_id,
            name: String::new(),
            register: Box::new(register),
            max_concurrency: 40,
            default_trigger_rule: TriggerRule::AllSuccess,
            nesting: crate::builders::map_parallel::NestingMode::Normal,
        }
    }
}

/// Reconstructs a DAG error from the failed DAG container's record.
///
/// The child context records the DAG error's wire type, for example
/// `DagInvalidTaskNameError`. The live child error and the replayed child
/// error carry the same record, so this one mapping restores the original
/// [`OperationErrorKind`] on both paths.
fn dag_error_from_child(err: OperationError) -> OperationError {
    let Some(wire) = err.wire().cloned() else {
        return err;
    };
    let Some(type_name) = wire.error_type() else {
        return err;
    };
    let detail = DagError::new(wire.error_message().unwrap_or_default().to_owned());
    let kind = match type_name {
        "DagInvalidTaskNameError" => OperationErrorKind::DagInvalidTaskName(detail),
        "DagDuplicateTaskError" => OperationErrorKind::DagDuplicateTask(detail),
        "DagForeignDependencyError" => OperationErrorKind::DagForeignDependency(detail),
        "DagCycleError" => OperationErrorKind::DagCycle(detail),
        "DagRegistrationClosedError" => OperationErrorKind::DagRegistrationClosed(detail),
        "DagInvalidTriggerRuleError" => OperationErrorKind::DagInvalidTriggerRule(detail),
        _ => return err,
    };
    let mut reconstructed = OperationError::from_kind(kind).with_wire(wire);
    if let Some(operation_id) = err.operation_id() {
        reconstructed =
            reconstructed.with_operation(operation_id, err.status().unwrap_or("FAILED"));
    }
    reconstructed
}

/// The placeholder failure after registration passes validation.
#[derive(Debug)]
struct DagNotImplemented;

impl fmt::Display for DagNotImplemented {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DAG execution is not implemented in this SDK build")
    }
}

impl std::error::Error for DagNotImplemented {}

/// The per-step native configuration, type-erased so the task builder keeps
/// the three type parameters the specification shows.
struct StepTaskConfig<O> {
    retry_strategy: Option<crate::RetryStrategy>,
    serdes: Option<Arc<dyn ErasedSerdes<O>>>,
    semantics: Option<crate::StepSemantics>,
    sub_type: Option<OperationSubType>,
    on_pause: Option<crate::OnPauseHook>,
}

impl<O> Default for StepTaskConfig<O> {
    fn default() -> Self {
        Self {
            retry_strategy: None,
            serdes: None,
            semantics: None,
            sub_type: None,
            on_pause: None,
        }
    }
}

/// Object-safe form of [`Serdes`], so a task builder can hold any serdes.
trait ErasedSerdes<T>: Send + Sync + 'static
where
    T: 'static,
{
    fn serialize_erased<'a>(
        &'a self,
        value: T,
        context: SerdesContext,
    ) -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send + 'a>>;

    fn deserialize_erased<'a>(
        &'a self,
        wire: String,
        context: SerdesContext,
    ) -> Pin<Box<dyn Future<Output = Result<T, BoxError>> + Send + 'a>>;
}

impl<T, S> ErasedSerdes<T> for S
where
    S: Serdes<T>,
    T: 'static,
{
    fn serialize_erased<'a>(
        &'a self,
        value: T,
        context: SerdesContext,
    ) -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send + 'a>> {
        Box::pin(Serdes::serialize(self, value, context))
    }

    fn deserialize_erased<'a>(
        &'a self,
        wire: String,
        context: SerdesContext,
    ) -> Pin<Box<dyn Future<Output = Result<T, BoxError>> + Send + 'a>> {
        Box::pin(Serdes::deserialize(self, wire, context))
    }
}

/// Adapts a type-erased serdes back to [`Serdes`].
struct ErasedSerdesAdapter<T>(Arc<dyn ErasedSerdes<T>>);

impl<T> Serdes<T> for ErasedSerdesAdapter<T>
where
    T: 'static,
{
    fn serialize(
        &self,
        value: T,
        context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send {
        self.0.serialize_erased(value, context)
    }

    fn deserialize(
        &self,
        wire: String,
        context: SerdesContext,
    ) -> impl Future<Output = Result<T, BoxError>> + Send {
        self.0.deserialize_erased(wire, context)
    }
}

/// Applies native step configuration and builds the operation future.
fn finish_step<O, F, Fut, S>(
    mut builder: crate::builders::StepBuilder<O, F, Fut, S>,
    retry_strategy: Option<crate::RetryStrategy>,
    semantics: Option<crate::StepSemantics>,
    sub_type: Option<OperationSubType>,
    on_pause: Option<crate::OnPauseHook>,
) -> DurableFuture<O>
where
    O: Send + 'static,
    F: FnOnce(StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    S: Serdes<O>,
{
    if let Some(strategy) = retry_strategy {
        builder = builder.retry_strategy(move |err, attempt| strategy(err, attempt));
    }
    if let Some(semantics) = semantics {
        builder = builder.semantics(semantics);
    }
    if let Some(sub_type) = sub_type {
        builder = builder.sub_type(sub_type);
    }
    if let Some(hook) = on_pause {
        builder = builder.on_pause(hook);
    }
    builder.future()
}

/// Builds the `start` of a step task.
fn step_start<O, F, Fut, S>(
    f: F,
    config: Arc<Mutex<StepTaskConfig<O>>>,
    default_serdes: Arc<S>,
) -> TaskStart
where
    O: Send + 'static,
    F: FnOnce(Deps, StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    S: Serdes<O>,
{
    TaskStart::new(move |context| {
        let TaskStartContext {
            ctx,
            task_id,
            name,
            deps,
        } = context;
        let op_id = ctx.claim_explicit_operation_id("step", &task_id);
        let config = {
            let mut guard = config.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let StepTaskConfig {
            retry_strategy,
            serdes,
            semantics,
            sub_type,
            on_pause,
        } = config;
        let default_serdes: Arc<dyn ErasedSerdes<O>> = default_serdes;
        let serdes = serdes.unwrap_or(default_serdes);
        let closure = move |step_ctx: StepContext| f(deps, step_ctx);
        let builder = ctx
            .step_at(op_id, closure)
            .name(name)
            .serdes(ErasedSerdesAdapter(serdes));
        let future = finish_step(builder, retry_strategy, semantics, sub_type, on_pause);
        Box::pin(async move {
            let value = future.await?;
            Ok(Box::new(value) as TaskValue)
        })
    })
}

/// Tracks whether a step builder still holds its closure.
mod step_builder_state {
    /// The closure storage for each builder state.
    pub trait ClosureSlot<F, const NAMED: bool> {
        /// `F` before naming and `()` after naming.
        type Value;
    }

    /// The marker that selects the closure storage.
    #[derive(Debug)]
    pub struct Marker;

    impl<F> ClosureSlot<F, false> for Marker {
        type Value = F;
    }

    impl<F> ClosureSlot<F, true> for Marker {
        type Value = ();
    }
}

use step_builder_state::{ClosureSlot, Marker};

/// Builder for a step task.
///
/// Created by [`DagContext::step`]. The builder needs
/// [`.name(...)`](StepTaskBuilder::name); only a named task can be used as a
/// dependency or handle. The builder does not implement [`Future`] and cannot
/// be awaited or spawned: the DAG scheduler runs the task.
///
/// Experimental: this struct may change or be removed in a future release.
#[must_use = "a task builder configures a task; drop it only after naming it"]
pub struct StepTaskBuilder<O, F, Fut, S = crate::JsonSerdes, const NAMED: bool = false>
where
    Marker: ClosureSlot<F, NAMED>,
{
    dag: DagContext,
    handle: TaskHandle<O>,
    name: String,
    deps: Vec<TaskHandleRef>,
    after: Vec<TaskHandleRef>,
    trigger_rule: Option<TriggerRule>,
    run_if: Option<RunIf>,
    closure: <Marker as ClosureSlot<F, NAMED>>::Value,
    config: Arc<Mutex<StepTaskConfig<O>>>,
    serdes: Arc<S>,
    _marker: PhantomData<fn() -> Fut>,
}

impl<O, F, Fut, S, const NAMED: bool> fmt::Debug for StepTaskBuilder<O, F, Fut, S, NAMED>
where
    Marker: ClosureSlot<F, NAMED>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StepTaskBuilder")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<O, F, Fut, S> StepTaskBuilder<O, F, Fut, S, false>
where
    O: Send + 'static,
    F: FnOnce(Deps, StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    S: Serdes<O>,
{
    /// Sets the task name and registers the task.
    ///
    /// Names must be 1 to 100 characters from `A-Z`, `a-z`, `0-9` and
    /// underscore, and must not contain `DAG_NODE_T_`.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn name(self, name: impl Into<String>) -> StepTaskBuilder<O, F, Fut, S, true> {
        let name = name.into();
        let Self {
            dag,
            handle: _,
            name: _,
            deps,
            after,
            trigger_rule,
            run_if,
            closure,
            config,
            serdes,
            _marker,
        } = self;
        let start = step_start(closure, Arc::clone(&config), Arc::clone(&serdes));
        let handle = task::<O>(
            &dag,
            name.clone(),
            deps,
            TaskConfig {
                ordering_deps: after,
                trigger_rule,
                run_if,
            },
            start,
        );
        StepTaskBuilder {
            dag,
            handle,
            name,
            deps: Vec::new(),
            after: Vec::new(),
            trigger_rule: None,
            run_if: None,
            closure: (),
            config,
            serdes,
            _marker: PhantomData,
        }
    }
}

impl<O: 'static, F, Fut, S, const NAMED: bool> StepTaskBuilder<O, F, Fut, S, NAMED>
where
    Marker: ClosureSlot<F, NAMED>,
{
    /// Adds data dependencies. The callback reads their results through
    /// [`Deps::get`].
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn deps(mut self, deps: &[&dyn AnyTaskHandle]) -> Self {
        if NAMED {
            self.handle.add_data_deps(deps);
        } else {
            self.deps.extend(deps.iter().map(|d| TaskHandleRef::of(*d)));
        }
        self
    }

    /// Adds ordering dependencies. They participate in the trigger rule and
    /// do not add values to [`Deps`].
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn after(mut self, deps: &[&dyn AnyTaskHandle]) -> Self {
        if NAMED {
            self.handle.add_ordering_deps(deps);
        } else {
            self.after
                .extend(deps.iter().map(|d| TaskHandleRef::of(*d)));
        }
        self
    }

    /// Sets the trigger rule, replacing any earlier rule.
    ///
    /// Only [`TriggerRule::AllSuccess`] is accepted in this release.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn trigger_rule(mut self, rule: TriggerRule) -> Self {
        if NAMED {
            self.handle.set_trigger_rule_ref(rule);
        } else {
            self.trigger_rule = Some(rule);
        }
        self
    }

    /// Sets a synchronous, deterministic predicate that runs after the
    /// trigger rule permits the task and before the operation starts.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn run_if<P>(mut self, predicate: P) -> Self
    where
        P: Fn(&Deps) -> bool + Send + Sync + 'static,
    {
        let predicate: RunIf = Arc::new(predicate);
        if NAMED {
            self.handle.set_run_if(predicate);
        } else {
            self.run_if = Some(predicate);
        }
        self
    }

    /// Runs `mutate` on the native step config when registration is open.
    ///
    /// After registration closes, the task keeps its config and the
    /// registration records [`OperationErrorKind::DagRegistrationClosed`].
    fn mutate_config(&self, mutate: impl FnOnce(&mut StepTaskConfig<O>)) {
        if NAMED {
            let mut state = self
                .dag
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if state.closed {
                record_late_registration(&mut state, &self.handle.name);
                return;
            }
        }
        let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        mutate(&mut config);
    }

    /// Sets the retry strategy for this task's step.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn retry_strategy<R>(self, strategy: R) -> Self
    where
        R: Fn(&crate::StepError, u32) -> crate::RetryDecision + Send + Sync + 'static,
    {
        self.mutate_config(|config| config.retry_strategy = Some(Box::new(strategy)));
        self
    }

    /// Sets the retry strategy from a
    /// [`RetryStrategyConfig`](crate::builders::RetryStrategyConfig).
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn retry_strategy_config(self, config: crate::builders::RetryStrategyConfig) -> Self {
        self.mutate_config(|current| current.retry_strategy = Some(config.into_retry_strategy()));
        self
    }

    /// Sets a custom serializer/deserializer for this task's result.
    ///
    /// The serdes becomes the builder's type parameter, as it does on a
    /// native step builder. Only the default `JsonSerdes` needs the result
    /// type to implement `Serialize` and `DeserializeOwned`.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn serdes<S2>(self, serdes: S2) -> StepTaskBuilder<O, F, Fut, S2, NAMED>
    where
        S2: Serdes<O>,
    {
        let serdes = Arc::new(serdes);
        let closed = NAMED && {
            let mut state = self
                .dag
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if state.closed {
                record_late_registration(&mut state, &self.handle.name);
                true
            } else {
                false
            }
        };
        if closed {
            return self.with_serdes(serdes);
        }
        {
            let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
            config.serdes = Some(serdes.clone());
        }
        self.with_serdes(serdes)
    }

    /// Replaces the builder's serdes type parameter.
    fn with_serdes<S2>(self, serdes: Arc<S2>) -> StepTaskBuilder<O, F, Fut, S2, NAMED> {
        let Self {
            dag,
            handle,
            name,
            deps,
            after,
            trigger_rule,
            run_if,
            closure,
            config,
            serdes: _,
            _marker: _,
        } = self;
        StepTaskBuilder {
            dag,
            handle,
            name,
            deps,
            after,
            trigger_rule,
            run_if,
            closure,
            config,
            serdes,
            _marker: PhantomData,
        }
    }

    /// Sets the execution semantics for this task's step.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn semantics(self, semantics: crate::StepSemantics) -> Self {
        self.mutate_config(|config| config.semantics = Some(semantics));
        self
    }

    /// Records a custom operation subtype for this task's step.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn sub_type(self, sub_type: OperationSubType) -> Self {
        self.mutate_config(|config| config.sub_type = Some(sub_type));
        self
    }

    /// Sets a hook that runs after this task's step pauses the execution.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn on_pause<H, HFut>(self, hook: H) -> Self
    where
        H: Fn(crate::StepPauseInfo) -> HFut + Send + Sync + 'static,
        HFut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        let hook: crate::OnPauseHook = Box::new(move |info| Box::pin(hook(info)));
        self.mutate_config(|config| config.on_pause = Some(hook));
        self
    }
}

impl<O, F, Fut, S> StepTaskBuilder<O, F, Fut, S, true>
where
    Marker: ClosureSlot<F, true>,
{
    /// Returns a clone of this task's handle.
    ///
    /// Use it to read the task's result in a dependent callback while the
    /// builder itself stays available for `.deps(...)`.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn handle(&self) -> TaskHandle<O> {
        self.handle.clone()
    }
}

impl<O, F, Fut, S> sealed::Sealed for StepTaskBuilder<O, F, Fut, S, true> where
    Marker: ClosureSlot<F, true>
{
}

impl<O, F, Fut, S> AnyTaskHandle for StepTaskBuilder<O, F, Fut, S, true>
where
    Marker: ClosureSlot<F, true>,
{
    fn __dag_token(&self) -> u64 {
        self.handle.__dag_token()
    }

    fn __task_index(&self) -> usize {
        self.handle.__task_index()
    }

    fn __task_name(&self) -> &str {
        self.handle.__task_name()
    }

    fn __task_id(&self) -> &str {
        self.handle.__task_id()
    }
}

#[cfg(all(test, feature = "test-util"))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::test_util::{LocalRunner, TestResult};

    fn kind_label(kind: &OperationErrorKind) -> String {
        match kind {
            OperationErrorKind::DagInvalidTaskName(_) => "invalid_task_name".to_owned(),
            OperationErrorKind::DagDuplicateTask(_) => "duplicate_task".to_owned(),
            OperationErrorKind::DagForeignDependency(_) => "foreign_dependency".to_owned(),
            OperationErrorKind::DagCycle(_) => "cycle".to_owned(),
            OperationErrorKind::DagRegistrationClosed(_) => "registration_closed".to_owned(),
            OperationErrorKind::DagInvalidTriggerRule(_) => "unsupported_trigger_rule".to_owned(),
            other => format!("other:{other}"),
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct DagOutcome {
        kind: String,
        operation_id: Option<String>,
        status: Option<String>,
    }

    #[derive(Debug, Clone, Default)]
    struct DagObservation {
        outcomes: Vec<DagOutcome>,
        register_calls: usize,
    }

    async fn observe_dag<F>(register: F) -> (TestResult<DagOutcome>, DagObservation)
    where
        F: FnOnce(&mut DagContext) + Clone + Send + Sync + 'static,
    {
        let observed = Arc::new(Mutex::new(DagObservation::default()));
        let seen = Arc::clone(&observed);
        let result = LocalRunner::new()
            .run(
                move |(): (), ctx: DurableContext| {
                    let register = register.clone();
                    let seen = Arc::clone(&seen);
                    async move {
                        let counted = {
                            let seen = Arc::clone(&seen);
                            move |d: &mut DagContext| {
                                {
                                    let mut seen =
                                        seen.lock().unwrap_or_else(PoisonError::into_inner);
                                    seen.register_calls += 1;
                                }
                                register(d);
                            }
                        };
                        let outcome = match ctx.dag(counted).name("d").await {
                            Ok(_) => DagOutcome {
                                kind: "ok".to_owned(),
                                operation_id: None,
                                status: None,
                            },
                            Err(err) => DagOutcome {
                                kind: kind_label(err.kind()),
                                operation_id: err.operation_id().map(str::to_owned),
                                status: err.status().map(str::to_owned),
                            },
                        };
                        seen.lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .outcomes
                            .push(outcome.clone());
                        ctx.wait(Duration::from_secs(1)).name("tail").await?;
                        Ok::<_, BoxError>(outcome)
                    }
                },
                (),
            )
            .await
            .expect("runner");
        let observation = observed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        (result, observation)
    }

    async fn run_dag<F>(register: F) -> TestResult<DagOutcome>
    where
        F: FnOnce(&mut DagContext) + Clone + Send + Sync + 'static,
    {
        observe_dag(register).await.0
    }

    fn assert_reconstructed(outcome: &DagOutcome) {
        assert!(outcome.operation_id.is_some(), "{outcome:?}");
        assert_eq!(outcome.status.as_deref(), Some("FAILED"), "{outcome:?}");
    }

    fn test_config() -> DagRunConfig {
        DagRunConfig {
            max_concurrency: 40,
            default_trigger_rule: TriggerRule::AllSuccess,
            nesting: crate::builders::map_parallel::NestingMode::Normal,
        }
    }

    fn take_start(d: &DagContext) -> TaskStart {
        let mut state = d.state.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(state.tasks.len(), 1, "one registered task");
        state.tasks.pop().expect("task").start
    }

    fn step(name: &'static str) -> impl FnOnce(&mut DagContext) + Clone + Send + Sync + 'static {
        move |d: &mut DagContext| {
            let _ = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name(name);
        }
    }

    #[test]
    fn task_ids_use_dag_scope_and_name() {
        let d = DagContext::test_context("1-2");
        let fetch = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("fetch");
        let fetch_handle = fetch.handle();
        assert_eq!(fetch_handle.task_id(), "1-2-DAG_NODE_T_fetch");
        assert_eq!(fetch_handle.name(), "fetch");
    }

    #[test]
    fn names_follow_the_spec_rules() {
        for valid in ["a", "A_1", "a".repeat(100).as_str()] {
            assert!(validate_task_name(valid), "{valid}");
        }
        for invalid in ["", "a-b", "a b", "a.b", "DAG_NODE_T_x", "xDAG_NODE_T_y"] {
            assert!(!validate_task_name(invalid), "{invalid}");
        }
        assert!(!validate_task_name(&"a".repeat(101)));
    }

    #[test]
    fn foreign_handle_from_another_dag_is_rejected() {
        let other = DagContext::test_context("2");
        let foreign = other
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("foreign");
        let mut d = DagContext::test_context("1");
        let register = {
            let foreign = foreign.handle.clone();
            move |d: &mut DagContext| {
                let _ = d
                    .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                    .name("local")
                    .deps(&[&foreign]);
            }
        };
        let err = d
            .run_registration(register)
            .expect_err("registration fails");
        let kind = err
            .downcast_ref::<OperationError>()
            .map(OperationError::kind)
            .expect("operation error");
        assert!(matches!(kind, OperationErrorKind::DagForeignDependency(_)));
    }

    #[test]
    fn late_registration_from_a_stored_clone_is_rejected() {
        let mut d = DagContext::test_context("1");
        let stored = d.clone();
        let _ = d.run_registration(|_| {});
        let _late = stored
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("late");
        let failure = d
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .failure
            .clone()
            .expect("late failure");
        assert!(matches!(failure, DagFailure::RegistrationClosed { .. }));
        assert!(matches!(
            failure.operation_error().kind(),
            OperationErrorKind::DagRegistrationClosed(_)
        ));
    }

    #[tokio::test]
    async fn late_registration_fails_live_and_replay() {
        let result = run_dag(|d: &mut DagContext| {
            d.test_after_close = Some(Box::new(|d| {
                let stored = d.clone();
                let _ = stored
                    .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                    .name("late");
            }));
        })
        .await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("registration_closed")
        );
        assert_reconstructed(result.output().expect("output"));
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[test]
    fn dag_errors_are_reconstructed_from_child_records() {
        let rows = [
            ("DagInvalidTaskNameError", "invalid_task_name"),
            ("DagDuplicateTaskError", "duplicate_task"),
            ("DagForeignDependencyError", "foreign_dependency"),
            ("DagCycleError", "cycle"),
            ("DagRegistrationClosedError", "registration_closed"),
            ("DagInvalidTriggerRuleError", "unsupported_trigger_rule"),
        ];
        for (wire_type, expected) in rows {
            let wire = crate::WireError::new(Some(wire_type), Some("detail"));
            let child = OperationError::from_kind(OperationErrorKind::ChildContext(
                crate::error::ChildContextError::new(
                    crate::ChildContextErrorKind::ChildFailed,
                    None,
                ),
            ))
            .with_wire(wire)
            .with_operation("op-1", "FAILED");
            let reconstructed = dag_error_from_child(child);
            assert_eq!(kind_label(reconstructed.kind()), expected);
            assert_eq!(reconstructed.operation_id(), Some("op-1"));
            assert_eq!(reconstructed.status(), Some("FAILED"));
            assert_eq!(
                reconstructed.wire().and_then(crate::WireError::error_type),
                Some(wire_type)
            );
        }
    }

    #[tokio::test]
    async fn invalid_task_name_fails_live_and_replay() {
        let result = run_dag(step("bad-name")).await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("invalid_task_name")
        );
        assert_reconstructed(result.output().expect("output"));
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[tokio::test]
    async fn duplicate_task_name_fails_live_and_replay() {
        let result = run_dag(|d: &mut DagContext| {
            let _ = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("same");
            let _ = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
                .name("same");
        })
        .await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("duplicate_task")
        );
        assert_reconstructed(result.output().expect("output"));
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[tokio::test]
    async fn foreign_dependency_fails_live_and_replay() {
        let result = run_dag(|d: &mut DagContext| {
            let other = DagContext::test_context("other");
            let foreign = other
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("foreign");
            let foreign = foreign.handle.clone();
            let _ = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("local")
                .deps(&[&foreign]);
        })
        .await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("foreign_dependency")
        );
        assert_reconstructed(result.output().expect("output"));
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[test]
    fn handle_typing_flows_into_the_callback() {
        let d = DagContext::test_context("1");
        let fetch = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(21_u32) })
            .name("fetch");
        let fetch_for_callback = fetch.handle();
        let _double = d
            .step(|deps, _ctx| async move {
                let value: u32 = deps.get(&fetch_for_callback)?;
                Ok::<_, BoxError>(value * 2)
            })
            .name("double")
            .deps(&[&fetch]);
    }

    #[tokio::test]
    async fn dependency_cycle_fails_live_and_replay() {
        let result = run_dag(|d: &mut DagContext| {
            let a = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("a");
            let b = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
                .name("b")
                .after(&[&a]);
            let _a = a.after(&[&b]);
        })
        .await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("cycle")
        );
        assert_reconstructed(result.output().expect("output"));
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[tokio::test]
    async fn unsupported_trigger_rule_fails_live_and_replay() {
        let result = run_dag(|d: &mut DagContext| {
            let _ = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("a")
                .trigger_rule(TriggerRule::AllDone);
        })
        .await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("unsupported_trigger_rule")
        );
        assert_reconstructed(result.output().expect("output"));
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[tokio::test]
    async fn valid_registration_reaches_not_implemented() {
        let result = LocalRunner::new()
            .run(
                |(): (), ctx: DurableContext| async move {
                    let err = ctx
                        .dag(|d| {
                            let _ = d
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                                .name("a");
                        })
                        .name("d")
                        .await
                        .expect_err("No task runs yet");
                    let message = format!("{err:#}");
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(message)
                },
                (),
            )
            .await
            .expect("runner");
        let message = result.output().expect("output");
        assert!(message.contains("not implemented"), "{message}");
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[tokio::test]
    async fn outer_context_operation_inside_register_is_context_misuse() {
        let result = LocalRunner::new()
            .run(
                |(): (), ctx: DurableContext| async move {
                    let outer = ctx.clone();
                    let _ = ctx
                        .dag(move |d| {
                            let _ = outer
                                .step(|_step_ctx| async { Ok::<_, BoxError>(1_u32) })
                                .name("outer");
                            let _ = d
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
                                .name("inner");
                        })
                        .name("d")
                        .await;
                    Ok::<_, BoxError>(())
                },
                (),
            )
            .await
            .expect("runner");
        assert!(result.is_failure(), "{result}");
        let message = result.error_message().unwrap_or_default();
        assert!(message.contains("context usage error"), "{message}");
    }

    #[test]
    fn deps_reads_only_successful_values() {
        let mut d = Deps::default();
        let handle = TaskHandle::<u32> {
            state: Arc::new(Mutex::new(DagState::default())),
            token: 1,
            index: 0,
            name: "a".to_owned(),
            task_id: "1-DAG_NODE_T_a".to_owned(),
            _marker: PhantomData,
        };
        d.insert("1-DAG_NODE_T_a".to_owned(), 7_u32);
        assert_eq!(d.get(&handle).expect("value"), 7);
        d.insert_skipped("1-DAG_NODE_T_a".to_owned(), SkipReason::TriggerRule);
        assert!(matches!(d.get(&handle), Err(DepsError::TaskSkipped { .. })));
        d.insert_failure("1-DAG_NODE_T_a".to_owned(), "boom".to_owned());
        assert!(matches!(d.get(&handle), Err(DepsError::TaskFailed { .. })));
    }

    #[test]
    fn deps_are_keyed_by_logical_task_id() {
        let local_context = DagContext::test_context("1");
        let local = local_context
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(7_u32) })
            .name("a")
            .handle();
        let other_context = DagContext::test_context("2");
        let other = other_context
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(99_u32) })
            .name("a")
            .handle();
        assert_eq!(local.name(), other.name());
        assert_ne!(local.task_id(), other.task_id());

        let mut deps = Deps::default();
        deps.insert(local.task_id().to_owned(), 7_u32);
        assert_eq!(deps.get(&local).expect("local value"), 7);
        assert!(matches!(
            deps.get(&other),
            Err(DepsError::TaskFailed { task, .. }) if task == "a"
        ));
    }

    #[test]
    fn trigger_rule_and_skip_reason_surface_is_usable() {
        let rules = [
            TriggerRule::AllSuccess,
            TriggerRule::AllFailed,
            TriggerRule::AllDone,
            TriggerRule::AnySuccess,
            TriggerRule::AnyFailed,
            TriggerRule::NoneFailed,
        ];
        let constants = [
            TriggerRule::ALL_SUCCESS,
            TriggerRule::ALL_FAILED,
            TriggerRule::ALL_DONE,
            TriggerRule::ANY_SUCCESS,
            TriggerRule::ANY_FAILED,
            TriggerRule::NONE_FAILED,
        ];
        for (rule, constant) in rules.into_iter().zip(constants) {
            assert_eq!(rule, constant);
        }

        assert_eq!(SkipReason::TRIGGER_RULE, SkipReason::TriggerRule);
        assert_eq!(SkipReason::RUN_IF_PREDICATE, SkipReason::RunIfPredicate);
    }

    #[test]
    fn kept_handle_mutations_after_close_leave_the_task_unchanged() {
        let d = DagContext::test_context("1");
        let a = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a");
        let b = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
            .name("b");
        d.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed = true;

        let _a = a.handle().after(&[&b]).trigger_rule(TriggerRule::AllDone);
        let state = d.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = state.tasks.first().expect("task a");
        assert!(entry.ordering_deps.is_empty());
        assert_eq!(entry.trigger_rule, None);
        assert!(matches!(
            state.failure,
            Some(DagFailure::RegistrationClosed { .. })
        ));
    }

    #[test]
    fn kept_builder_mutations_after_close_leave_the_task_unchanged() {
        let d = DagContext::test_context("1");
        let builder = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a");
        d.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed = true;

        let builder = builder
            .deps(&[])
            .after(&[])
            .trigger_rule(TriggerRule::AllDone)
            .run_if(|_| true)
            .retry_strategy(|_, _| crate::RetryDecision::Stop)
            .retry_strategy_config(crate::builders::RetryStrategyConfig::builder().build())
            .serdes(crate::JsonSerdes)
            .semantics(crate::StepSemantics::AtLeastOnce)
            .sub_type(OperationSubType::STEP)
            .on_pause(|_| async { Ok::<_, BoxError>(()) });

        let state = d.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = state.tasks.first().expect("task a");
        assert!(entry.data_deps.is_empty());
        assert!(entry.ordering_deps.is_empty());
        assert_eq!(entry.trigger_rule, None);
        assert!(entry.run_if.is_none());
        assert!(matches!(
            state.failure,
            Some(DagFailure::RegistrationClosed { .. })
        ));
        drop(state);

        let config = builder
            .config
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert!(config.retry_strategy.is_none());
        assert!(config.serdes.is_none());
        assert!(config.semantics.is_none());
        assert!(config.sub_type.is_none());
        assert!(config.on_pause.is_none());
    }

    #[test]
    fn late_handle_mutation_after_the_dag_ends_fails_the_execution() {
        let mut d = DagContext::test_context("1");
        let handle = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a")
            .handle();
        let _ = d.run_registration(|_| {});

        let _ = handle.after(&[]);
        let fatal = d.ctx.coordinator().fatal_error().expect("fatal error");
        assert_eq!(fatal.error_type, "DagRegistrationClosedError");
        assert!(fatal.error_message.contains('a'), "{fatal:?}");
    }

    #[test]
    fn late_builder_mutation_after_the_dag_ends_fails_the_execution() {
        let mut d = DagContext::test_context("1");
        let builder = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a");
        let _ = d.run_registration(|_| {});

        let _ = builder.retry_strategy(|_, _| crate::RetryDecision::Stop);
        let fatal = d.ctx.coordinator().fatal_error().expect("fatal error");
        assert_eq!(fatal.error_type, "DagRegistrationClosedError");
        assert!(fatal.error_message.contains('a'), "{fatal:?}");
    }

    #[test]
    fn unnamed_builder_setters_after_the_dag_ends_do_not_fail_the_execution() {
        let mut d = DagContext::test_context("1");
        let _ = d.run_registration(|_| {});

        let builder = d.step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) });
        let builder = builder
            .retry_strategy(|_, _| crate::RetryDecision::Stop)
            .retry_strategy_config(crate::builders::RetryStrategyConfig::builder().build())
            .semantics(crate::StepSemantics::AtLeastOnce)
            .sub_type(OperationSubType::STEP)
            .on_pause(|_| async { Ok::<_, BoxError>(()) })
            .serdes(crate::JsonSerdes);
        assert!(
            d.ctx.coordinator().fatal_error().is_none(),
            "an unnamed builder is not a late registration"
        );

        let _ = builder.name("late");
        let fatal = d.ctx.coordinator().fatal_error().expect("fatal error");
        assert_eq!(fatal.error_type, "DagRegistrationClosedError");
        assert!(fatal.error_message.contains("late"), "{fatal:?}");
    }

    #[test]
    fn named_builder_serdes_after_the_dag_ends_fails_the_execution() {
        let mut d = DagContext::test_context("1");
        let builder = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a");
        let _ = d.run_registration(|_| {});

        let _ = builder.serdes(crate::JsonSerdes);
        let fatal = d.ctx.coordinator().fatal_error().expect("fatal error");
        assert_eq!(fatal.error_type, "DagRegistrationClosedError");
    }

    #[test]
    fn the_first_registration_error_wins() {
        let mut d = DagContext::test_context("1");
        let err = d
            .run_registration(|d| {
                let _ = d
                    .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                    .name("bad-name");
                let _ = d
                    .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
                    .name("ok");
                let _ = d
                    .step(|_deps, _ctx| async { Ok::<_, BoxError>(3_u32) })
                    .name("ok");
            })
            .expect_err("registration fails");
        let kind = err
            .downcast_ref::<OperationError>()
            .map(OperationError::kind)
            .expect("operation error");
        assert!(
            matches!(kind, OperationErrorKind::DagInvalidTaskName(_)),
            "{kind:?}"
        );
    }

    /// A captured value whose destructor calls a handle method.
    struct Reenter {
        handle: Mutex<Option<TaskHandle<u32>>>,
    }

    impl Drop for Reenter {
        fn drop(&mut self) {
            let handle = self
                .handle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(handle) = handle {
                let _ = handle.after(&[]);
            }
        }
    }

    #[test]
    fn a_captured_destructor_may_call_a_handle_method_when_the_dag_ends() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut d = DagContext::test_context("1");
            let reenter = Arc::new(Reenter {
                handle: Mutex::new(None),
            });
            let captured = Arc::clone(&reenter);
            let handle = d
                .step(move |_deps, _ctx| {
                    let _ = &captured;
                    async { Ok::<_, BoxError>(1_u32) }
                })
                .name("a")
                .handle();
            *reenter
                .handle
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(handle);
            drop(reenter);
            let _ = d.run_registration(|_| {});
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(10))
            .expect("run_registration returned without a deadlock");
    }

    #[test]
    fn stored_task_starts_are_released_when_the_dag_ends() {
        let weak = {
            let captured = Arc::new(7_u32);
            let weak = Arc::downgrade(&captured);
            let mut d = DagContext::test_context("1");
            let a = d
                .step({
                    let captured = Arc::clone(&captured);
                    move |_deps, _ctx| {
                        let _ = &captured;
                        async { Ok::<_, BoxError>(1_u32) }
                    }
                })
                .name("a");
            let b_builder = d
                .step({
                    let a = a.handle();
                    move |_deps, _ctx| {
                        let _ = &a;
                        async { Ok::<_, BoxError>(2_u32) }
                    }
                })
                .name("b");
            drop(captured);
            let _ = d.run_registration(|_| {});
            drop(a);
            drop(b_builder);
            drop(d);
            weak
        };
        assert!(
            weak.upgrade().is_none(),
            "the callback's captured Arc is still alive"
        );
    }

    struct Plain(u32);

    struct PlainSerdes;

    impl Serdes<Plain> for PlainSerdes {
        fn serialize(
            &self,
            value: Plain,
            _context: SerdesContext,
        ) -> impl Future<Output = Result<String, BoxError>> + Send {
            std::future::ready(Ok(value.0.to_string()))
        }

        fn deserialize(
            &self,
            wire: String,
            _context: SerdesContext,
        ) -> impl Future<Output = Result<Plain, BoxError>> + Send {
            std::future::ready(wire.parse::<u32>().map(Plain).map_err(Into::into))
        }
    }

    #[tokio::test]
    async fn stored_step_start_uses_custom_serdes_without_serde_bounds() {
        let result = LocalRunner::new()
            .run(
                |(): (), ctx: DurableContext| async move {
                    let d = DagContext::new(ctx.clone(), test_config());
                    let builder = d
                        .step(|_deps, _ctx| async { Ok::<_, BoxError>(Plain(7)) })
                        .serdes(PlainSerdes)
                        .name("plain");
                    let task_id = builder.handle().task_id().to_owned();
                    let start = take_start(&d);
                    let value = start
                        .run(TaskStartContext {
                            ctx: ctx.clone(),
                            task_id,
                            name: "plain".to_owned(),
                            deps: Deps::default(),
                        })
                        .await?;
                    let plain = value
                        .downcast::<Plain>()
                        .map_err(|_| "unexpected result type")?;
                    Ok::<_, BoxError>(plain.0)
                },
                (),
            )
            .await
            .expect("runner");
        assert!(result.is_success(), "{result:?}");
        assert_eq!(result.output(), Some(&7));
        let op = result.operation("plain").expect("step record");
        assert!(op.succeeded(), "{op:?}");
        assert_eq!(op.result(), Some("7"));
    }

    #[tokio::test]
    async fn stored_step_start_applies_retry_and_subtype() {
        let result = LocalRunner::new()
            .run(
                |(): (), ctx: DurableContext| async move {
                    let d = DagContext::new(ctx.clone(), test_config());
                    let builder = d
                        .step(|_deps, step_ctx| async move {
                            if step_ctx.attempt() == 1 {
                                return Err::<u32, BoxError>("down".into());
                            }
                            Ok(step_ctx.attempt())
                        })
                        .name("r")
                        .retry_strategy(|_err, _attempt| {
                            crate::RetryDecision::retry(Duration::from_secs(1))
                        })
                        .sub_type(OperationSubType::new("Payment").expect("valid subtype"));
                    let task_id = builder.handle().task_id().to_owned();
                    let start = take_start(&d);
                    let value = start
                        .run(TaskStartContext {
                            ctx: ctx.clone(),
                            task_id,
                            name: "r".to_owned(),
                            deps: Deps::default(),
                        })
                        .await?;
                    let value = value
                        .downcast::<u32>()
                        .map_err(|_| "unexpected result type")?;
                    Ok::<_, BoxError>(*value)
                },
                (),
            )
            .await
            .expect("runner");
        assert!(result.is_success(), "{result:?}");
        assert_eq!(result.output(), Some(&2));
        let op = result.operation("r").expect("step record");
        assert_eq!(op.sub_type(), Some("Payment"));
        match op.details() {
            crate::test_util::TestOperationDetails::Step(step) => assert_eq!(step.attempt(), 1),
            _ => assert_eq!(op.kind(), crate::OperationKind::Step),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stored_step_start_applies_native_semantics() {
        let elapsed = Arc::new(Mutex::new(None));
        let seen = Arc::clone(&elapsed);
        let result = LocalRunner::new()
            .checkpoint_latency(Duration::from_millis(300))
            .run(
                move |(): (), ctx: DurableContext| {
                    let seen = Arc::clone(&seen);
                    async move {
                        let d = DagContext::new(ctx.clone(), test_config());
                        let builder = d
                            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                            .name("s")
                            .semantics(crate::StepSemantics::AtLeastOnce);
                        let task_id = builder.handle().task_id().to_owned();
                        let start = take_start(&d);
                        let begin = tokio::time::Instant::now();
                        let value = start
                            .run(TaskStartContext {
                                ctx: ctx.clone(),
                                task_id,
                                name: "s".to_owned(),
                                deps: Deps::default(),
                            })
                            .await?;
                        let value = value
                            .downcast::<u32>()
                            .map_err(|_| "unexpected result type")?;
                        *seen.lock().unwrap_or_else(PoisonError::into_inner) =
                            Some(begin.elapsed());
                        Ok::<_, BoxError>(*value)
                    }
                },
                (),
            )
            .await
            .expect("runner");
        assert!(result.is_success(), "{result:?}");
        assert_eq!(
            *elapsed.lock().unwrap_or_else(PoisonError::into_inner),
            Some(Duration::from_millis(600))
        );
    }

    #[tokio::test]
    async fn stored_step_start_runs_the_pause_hook() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        let mut run = LocalRunner::new().run(
            move |(): (), ctx: DurableContext| {
                let calls = Arc::clone(&hook_calls);
                async move {
                    let d = DagContext::new(ctx.clone(), test_config());
                    let builder = d
                        .step(|_deps, step_ctx| async move {
                            if step_ctx.attempt() == 1 {
                                return Err::<u32, BoxError>("down".into());
                            }
                            Ok(step_ctx.attempt())
                        })
                        .name("p")
                        .retry_strategy(|_err, attempt| {
                            crate::RetryDecision::retry(Duration::from_secs(1))
                                .with_pause(attempt == 1)
                        })
                        .on_pause(move |_info| {
                            let calls = Arc::clone(&calls);
                            async move {
                                calls.fetch_add(1, Ordering::SeqCst);
                                Ok(())
                            }
                        });
                    let task_id = builder.handle().task_id().to_owned();
                    let start = take_start(&d);
                    let value = start
                        .run(TaskStartContext {
                            ctx: ctx.clone(),
                            task_id,
                            name: "p".to_owned(),
                            deps: Deps::default(),
                        })
                        .await?;
                    let value = value
                        .downcast::<u32>()
                        .map_err(|_| "unexpected result type")?;
                    Ok::<_, BoxError>(*value)
                }
            },
            (),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut run)
                .await
                .is_err(),
            "the paused run does not finish"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1, "the hook ran once");

        run.resume().await.expect("resume");
        let result = run.await.expect("runner");
        assert!(result.is_success(), "{result:?}");
        assert_eq!(result.output(), Some(&2));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the hook does not run on replay"
        );
    }

    #[tokio::test]
    async fn acyclic_chain_and_diamond_reach_not_implemented() {
        let result = LocalRunner::new()
            .run(
                |(): (), ctx: DurableContext| async move {
                    let err = ctx
                        .dag(|d| {
                            let a = d
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                                .name("a");
                            let b = d
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
                                .name("b")
                                .deps(&[&a]);
                            let c = d
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(3_u32) })
                                .name("c")
                                .after(&[&a]);
                            let _d = d
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(4_u32) })
                                .name("d")
                                .deps(&[&b])
                                .after(&[&c]);
                        })
                        .name("d")
                        .await
                        .expect_err("no task runs yet");
                    let message = format!("{err:#}");
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(message)
                },
                (),
            )
            .await
            .expect("runner");
        let message = result.output().expect("output");
        assert!(message.contains("not implemented"), "{message}");
        assert!(!message.contains("cycle"), "{message}");
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[test]
    fn pre_name_dependencies_are_buffered_and_validated() {
        let mut d = DagContext::test_context("1");
        let a = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a");
        let _b = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) })
            .deps(&[&a])
            .after(&[&a])
            .trigger_rule(TriggerRule::AllSuccess)
            .name("b");
        let state = d.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = state.tasks.get(1).expect("task b");
        assert_eq!(entry.data_deps.len(), 1);
        assert_eq!(entry.ordering_deps.len(), 1);
        assert_eq!(entry.trigger_rule, Some(TriggerRule::AllSuccess));
        drop(state);
        let err = d.run_registration(|_| {}).expect_err("no task runs yet");
        assert!(format!("{err:#}").contains("not implemented"), "{err:#}");
    }

    #[test]
    fn pre_name_foreign_dependencies_are_rejected() {
        for data in [true, false] {
            let other = DagContext::test_context("2");
            let foreign = other
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("foreign")
                .handle();
            let mut d = DagContext::test_context("1");
            let _local = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("local");
            let builder = d.step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) });
            let _ = if data {
                builder.deps(&[&foreign]).name("x")
            } else {
                builder.after(&[&foreign]).name("x")
            };
            let err = d.run_registration(|_| {}).expect_err("foreign dependency");
            let kind = err
                .downcast_ref::<OperationError>()
                .map(OperationError::kind)
                .expect("operation error");
            assert!(
                matches!(kind, OperationErrorKind::DagForeignDependency(_)),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn pre_name_dependency_cycles_are_rejected() {
        for data in [true, false] {
            let mut d = DagContext::test_context("1");
            let a = d
                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                .name("a");
            let builder = d.step(|_deps, _ctx| async { Ok::<_, BoxError>(2_u32) });
            let b = if data {
                builder.deps(&[&a]).name("b")
            } else {
                builder.after(&[&a]).name("b")
            };
            let _a = a.after(&[&b]);
            let err = d.run_registration(|_| {}).expect_err("cycle");
            let kind = err
                .downcast_ref::<OperationError>()
                .map(OperationError::kind)
                .expect("operation error");
            assert!(matches!(kind, OperationErrorKind::DagCycle(_)), "{kind:?}");
        }
    }

    #[test]
    fn pre_name_trigger_rule_is_applied() {
        let mut d = DagContext::test_context("1");
        let _ = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .trigger_rule(TriggerRule::AllDone)
            .name("a");
        let err = d
            .run_registration(|_| {})
            .expect_err("unsupported trigger rule");
        let kind = err
            .downcast_ref::<OperationError>()
            .map(OperationError::kind)
            .expect("operation error");
        assert!(
            matches!(kind, OperationErrorKind::DagInvalidTriggerRule(_)),
            "{kind:?}"
        );
    }

    #[tokio::test]
    async fn replay_observes_one_kind_and_one_register_call() {
        let (result, observed) = observe_dag(step("bad-name")).await;
        assert_eq!(
            result.output().map(|outcome| outcome.kind.as_str()),
            Some("invalid_task_name")
        );
        assert!(result.invocation_count() >= 2, "{result}");
        assert_eq!(observed.register_calls, 1, "{observed:?}");
        assert!(observed.outcomes.len() >= 2, "{observed:?}");
        assert!(
            observed
                .outcomes
                .iter()
                .all(|outcome| outcome.kind == "invalid_task_name"),
            "{observed:?}"
        );
    }

    #[tokio::test]
    async fn late_name_after_dag_returns_fails_the_execution() {
        let slot: Arc<Mutex<Option<DagContext>>> = Arc::new(Mutex::new(None));
        let stored = Arc::clone(&slot);
        let result = LocalRunner::new()
            .run(
                move |(): (), ctx: DurableContext| {
                    let stored = Arc::clone(&stored);
                    async move {
                        let register_slot = Arc::clone(&stored);
                        let _ = ctx
                            .dag(move |d| {
                                *register_slot.lock().unwrap_or_else(PoisonError::into_inner) =
                                    Some(d.clone());
                            })
                            .name("d")
                            .await;
                        let late = stored
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clone()
                            .expect("stored clone");
                        let _ = late
                            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                            .name("late");
                        ctx.wait(Duration::from_secs(1)).name("tail").await?;
                        Ok::<_, BoxError>(())
                    }
                },
                (),
            )
            .await
            .expect("runner");
        assert!(result.is_failure(), "{result:?}");
        assert_eq!(
            result.error_type(),
            Some("DagRegistrationClosedError"),
            "{result:?}"
        );
        assert!(
            result.error_message().unwrap_or_default().contains("late"),
            "{result:?}"
        );
        // The fatal error ends the execution on the first invocation. The
        // next test reaches a late call on a replayed invocation.
        assert_eq!(result.invocation_count(), 1, "{result}");
    }

    #[tokio::test]
    async fn late_name_on_a_replayed_invocation_fails_the_execution() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let result = LocalRunner::new()
            .run(
                move |(): (), ctx: DurableContext| {
                    let calls = Arc::clone(&handler_calls);
                    async move {
                        let mut d = DagContext::new(ctx.clone(), test_config());
                        let _ = d.run_registration(|_| {});
                        let stored = d.clone();
                        let invocation = calls.fetch_add(1, Ordering::SeqCst);
                        ctx.wait(Duration::from_secs(1)).name("tail").await?;
                        if invocation > 0 {
                            let _ = stored
                                .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
                                .name("late");
                        }
                        Ok::<_, BoxError>(())
                    }
                },
                (),
            )
            .await
            .expect("runner");
        assert!(result.is_failure(), "{result:?}");
        assert_eq!(
            result.error_type(),
            Some("DagRegistrationClosedError"),
            "{result:?}"
        );
        assert!(
            result.error_message().unwrap_or_default().contains("late"),
            "{result:?}"
        );
        assert!(result.invocation_count() >= 2, "{result}");
    }

    #[test]
    fn task_handle_methods_are_usable() {
        let d = DagContext::test_context("1");
        let handle = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .name("a")
            .handle();
        let handle = handle.after(&[]);
        let handle = handle.trigger_rule(TriggerRule::AllDone);
        handle.set_run_if(Arc::new(|_| true));
    }

    #[test]
    fn dag_builder_configuration_is_usable() {
        let ctx = DurableContext::test_context();
        let _builder = ctx
            .dag(|_| {})
            .name("d")
            .max_concurrency(1)
            .default_trigger_rule(TriggerRule::AllSuccess)
            .nesting(crate::builders::map_parallel::NestingMode::Normal);
    }

    #[test]
    fn step_builder_configuration_is_usable() {
        let d = DagContext::test_context("1");
        let builder = d
            .step(|_deps, _ctx| async { Ok::<_, BoxError>(1_u32) })
            .run_if(|_| true)
            .retry_strategy(|_, _| crate::RetryDecision::retry(Duration::from_secs(1)))
            .retry_strategy_config(crate::builders::RetryStrategyConfig::builder().build())
            .serdes(crate::JsonSerdes)
            .semantics(crate::StepSemantics::AtLeastOnce)
            .sub_type(OperationSubType::STEP)
            .on_pause(|_| async { Ok::<_, BoxError>(()) });
        let _ = builder.name("configured");
    }

    mod reexports {
        #[test]
        fn builders_reexports_are_crate_visible() {
            use crate::builders as b;

            fn assert_type<T: ?Sized>() {
                let _: Option<&T> = None;
            }

            assert_type::<b::DagBuilder>();
            assert_type::<b::DagContext>();
            assert_type::<b::DagResult>();
            assert_type::<b::Deps>();
            assert_type::<b::DepsError>();
            assert_type::<b::SkipReason>();
            assert_type::<b::StepTaskBuilder<u32, (), ()>>();
            assert_type::<b::TaskHandle<u32>>();
            assert_type::<b::TriggerRule>();
            assert_type::<dyn b::AnyTaskHandle>();
        }
    }
}
