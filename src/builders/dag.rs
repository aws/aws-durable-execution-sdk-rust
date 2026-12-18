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

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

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
/// [`OperationErrorKind::DagUnsupportedTriggerRule`].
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
        /// The dependency's native error.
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
///
/// ```compile_fail
/// // A type outside the SDK cannot implement the sealed trait.
/// use aws_durable_execution_sdk::builders::AnyTaskHandle;
///
/// struct Fake;
/// impl AnyTaskHandle for Fake {
///     fn __dag_token(&self) -> u64 { 0 }
///     fn __task_index(&self) -> usize { 0 }
///     fn __task_name(&self) -> &str { "fake" }
///     fn __task_id(&self) -> &str { "1-DAG_NODE_T_fake" }
/// }
/// ```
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
    /// values to resolved [`Deps`].
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn after(self, deps: &[&dyn AnyTaskHandle]) -> Self {
        self.add_ordering_deps(deps);
        self
    }

    /// Sets the trigger rule for this task, replacing any earlier rule.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn trigger_rule(self, rule: TriggerRule) -> Self {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = state.tasks.get_mut(self.index) {
            entry.trigger_rule = Some(rule);
        }
        drop(state);
        self
    }

    fn add_data_deps(&self, deps: &[&dyn AnyTaskHandle]) {
        let refs: Vec<TaskHandleRef> = deps.iter().map(|d| TaskHandleRef::of(*d)).collect();
        self.add_data_dep_refs(&refs);
    }

    fn add_data_dep_refs(&self, refs: &[TaskHandleRef]) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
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
        if let Some(entry) = state.tasks.get_mut(self.index) {
            entry.trigger_rule = Some(rule);
        }
    }

    fn set_run_if(&self, run_if: RunIf) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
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
    /// The claimed operation ID of the task.
    pub(crate) op_id: OperationId,
    /// The task's logical ID.
    #[expect(
        dead_code,
        reason = "the DAG scheduler passes the logical task ID to task starts in a later task"
    )]
    pub(crate) task_id: String,
    /// The task's name.
    pub(crate) name: String,
    /// The resolved dependency values.
    pub(crate) deps: Deps,
}

/// Runs a task's native operation under its explicit ID.
///
/// Internal: the scheduler calls this at task execution time. T2 has no
/// scheduler, so nothing calls it yet.
pub(crate) struct TaskStart {
    run: Box<dyn FnOnce(TaskStartContext) -> TaskFuture + Send>,
}

impl TaskStart {
    pub(crate) fn new(run: impl FnOnce(TaskStartContext) -> TaskFuture + Send + 'static) -> Self {
        Self { run: Box::new(run) }
    }

    /// Runs the task (internal).
    #[expect(
        dead_code,
        reason = "the DAG scheduler runs registered tasks in a later task"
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
    #[expect(
        dead_code,
        reason = "the DAG scheduler calls start to run the task in a later task"
    )]
    start: TaskStart,
}

#[derive(Default)]
struct DagState {
    closed: bool,
    tasks: Vec<TaskEntry>,
    by_name: HashMap<String, usize>,
    failure: Option<DagFailure>,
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
                OperationErrorKind::DagUnsupportedTriggerRule(detail)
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
        record_failure(
            &mut state,
            DagFailure::RegistrationClosed { task: name.clone() },
        );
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
/// clone of this context shares the registration state, so a clone used after
/// `register` returns records a
/// [`OperationErrorKind::DagRegistrationClosed`] failure.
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
        Self {
            state: Arc::new(Mutex::new(DagState::default())),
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
        O: Serialize + DeserializeOwned + Send + 'static,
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
            _marker: PhantomData,
        }
    }

    /// Runs `register`, closes the registration, validates it, and returns
    /// the T2 not-implemented error when validation passes.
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
        let failure = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.validate_locked(&mut state);
            state.failure.take()
        };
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
        Self {
            state: Arc::new(Mutex::new(DagState::default())),
            token: NEXT_DAG_TOKEN.fetch_add(1, Ordering::Relaxed),
            dag_id: dag_id.to_owned(),
            ctx: DurableContext::test_context(),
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
    /// The default is 40. T2 runs no task, so the value is stored for the
    /// scheduler.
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
        "DagUnsupportedTriggerRuleError" => OperationErrorKind::DagUnsupportedTriggerRule(detail),
        _ => return err,
    };
    let mut reconstructed = OperationError::from_kind(kind).with_wire(wire);
    if let Some(operation_id) = err.operation_id() {
        reconstructed =
            reconstructed.with_operation(operation_id, err.status().unwrap_or("FAILED"));
    }
    reconstructed
}

/// The T2 placeholder failure after registration passes validation.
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
    O: Serialize + DeserializeOwned + Send + 'static,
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
fn step_start<O, F, Fut>(f: F, config: Arc<Mutex<StepTaskConfig<O>>>) -> TaskStart
where
    O: Serialize + DeserializeOwned + Send + 'static,
    F: FnOnce(Deps, StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
{
    TaskStart::new(move |context| {
        let TaskStartContext {
            ctx,
            op_id,
            name,
            deps,
            ..
        } = context;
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
        let closure = move |step_ctx: StepContext| f(deps, step_ctx);
        let builder = ctx.step_at(op_id, closure).name(name);
        let future = if let Some(serdes) = serdes {
            finish_step(
                builder.serdes(ErasedSerdesAdapter(serdes)),
                retry_strategy,
                semantics,
                sub_type,
                on_pause,
            )
        } else {
            finish_step(builder, retry_strategy, semantics, sub_type, on_pause)
        };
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
pub struct StepTaskBuilder<O, F, Fut, const NAMED: bool = false>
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
    _marker: PhantomData<fn() -> Fut>,
}

impl<O, F, Fut, const NAMED: bool> fmt::Debug for StepTaskBuilder<O, F, Fut, NAMED>
where
    Marker: ClosureSlot<F, NAMED>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StepTaskBuilder")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<O, F, Fut> StepTaskBuilder<O, F, Fut, false>
where
    O: Serialize + DeserializeOwned + Send + 'static,
    F: FnOnce(Deps, StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
{
    /// Sets the task name and registers the task.
    ///
    /// Names must be 1 to 100 characters from `A-Z`, `a-z`, `0-9` and
    /// underscore, and must not contain `DAG_NODE_T_`.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn name(self, name: impl Into<String>) -> StepTaskBuilder<O, F, Fut, true> {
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
            _marker,
        } = self;
        let start = step_start(closure, Arc::clone(&config));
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
            _marker: PhantomData,
        }
    }
}

impl<O: 'static, F, Fut, const NAMED: bool> StepTaskBuilder<O, F, Fut, NAMED>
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

    /// Sets the retry strategy for this task's step.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn retry_strategy<R>(self, strategy: R) -> Self
    where
        R: Fn(&crate::StepError, u32) -> crate::RetryDecision + Send + Sync + 'static,
    {
        let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        config.retry_strategy = Some(Box::new(strategy));
        drop(config);
        self
    }

    /// Sets the retry strategy from a
    /// [`RetryStrategyConfig`](crate::builders::RetryStrategyConfig).
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn retry_strategy_config(self, config: crate::builders::RetryStrategyConfig) -> Self {
        let mut current = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        current.retry_strategy = Some(config.into_retry_strategy());
        drop(current);
        self
    }

    /// Sets a custom serializer/deserializer for this task's result.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn serdes<S2>(self, serdes: S2) -> Self
    where
        S2: Serdes<O>,
    {
        let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        config.serdes = Some(Arc::new(serdes));
        drop(config);
        self
    }

    /// Sets the execution semantics for this task's step.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn semantics(self, semantics: crate::StepSemantics) -> Self {
        let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        config.semantics = Some(semantics);
        drop(config);
        self
    }

    /// Records a custom operation subtype for this task's step.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn sub_type(self, sub_type: OperationSubType) -> Self {
        let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        config.sub_type = Some(sub_type);
        drop(config);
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
        let mut config = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        config.on_pause = Some(hook);
        drop(config);
        self
    }
}

impl<O, F, Fut> StepTaskBuilder<O, F, Fut, true>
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

impl<O, F, Fut> sealed::Sealed for StepTaskBuilder<O, F, Fut, true> where
    Marker: ClosureSlot<F, true>
{
}

impl<O, F, Fut> AnyTaskHandle for StepTaskBuilder<O, F, Fut, true>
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

impl<O, F, Fut> std::ops::Deref for StepTaskBuilder<O, F, Fut, true>
where
    Marker: ClosureSlot<F, true>,
{
    type Target = TaskHandle<O>;

    fn deref(&self) -> &Self::Target {
        &self.handle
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
            OperationErrorKind::DagUnsupportedTriggerRule(_) => {
                "unsupported_trigger_rule".to_owned()
            }
            other => format!("other:{other}"),
        }
    }

    async fn run_dag<F>(register: F) -> TestResult<String>
    where
        F: FnOnce(&mut DagContext) + Clone + Send + Sync + 'static,
    {
        LocalRunner::new()
            .run(
                move |(): (), ctx: DurableContext| {
                    let register = register.clone();
                    async move {
                        let kind = match ctx.dag(register).name("d").await {
                            Ok(_) => "ok".to_owned(),
                            Err(err) => kind_label(err.kind()),
                        };
                        ctx.wait(Duration::from_secs(1)).name("tail").await?;
                        Ok::<_, BoxError>(kind)
                    }
                },
                (),
            )
            .await
            .expect("runner")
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
        assert_eq!(fetch.task_id(), "1-2-DAG_NODE_T_fetch");
        assert_eq!(fetch.name(), "fetch");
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
        assert_eq!(result.output(), Some(&"registration_closed".to_owned()));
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
            ("DagUnsupportedTriggerRuleError", "unsupported_trigger_rule"),
        ];
        for (wire_type, expected) in rows {
            let wire = crate::WireError::new(Some(wire_type), Some("detail"));
            let child = OperationError::from_kind(OperationErrorKind::ChildContext(
                crate::error::ChildContextError::new(
                    crate::ChildContextErrorKind::ChildFailed,
                    None,
                ),
            ))
            .with_wire(wire);
            let reconstructed = dag_error_from_child(child);
            assert_eq!(kind_label(reconstructed.kind()), expected);
            assert_eq!(
                reconstructed.wire().and_then(crate::WireError::error_type),
                Some(wire_type)
            );
        }
    }

    #[tokio::test]
    async fn invalid_task_name_fails_live_and_replay() {
        let result = run_dag(step("bad-name")).await;
        assert_eq!(result.output(), Some(&"invalid_task_name".to_owned()));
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
        assert_eq!(result.output(), Some(&"duplicate_task".to_owned()));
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
        assert_eq!(result.output(), Some(&"foreign_dependency".to_owned()));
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
        assert_eq!(result.output(), Some(&"cycle".to_owned()));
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
            result.output(),
            Some(&"unsupported_trigger_rule".to_owned())
        );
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
                        .expect_err("T2 does not run tasks");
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
