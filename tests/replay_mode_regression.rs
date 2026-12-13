//! Native replay-mode behavior for shapes that write records under an
//! enclosing context: nested virtual children and flat map/parallel
//! containers. These handlers use no explicit-ID operations. Their replay
//! flags, log filtering, and lifecycle events must stay the counter-only
//! behavior of the native SDK.

#![expect(clippy::expect_used)] // reason: test assertions

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_durable_execution_sdk as durable;
use durable::builders::map_parallel::NestingMode;
use durable::plugin::{HookWork, InvocationInfo, OperationInfo, Plugin, PluginFactory};
use durable::test_util::LocalRunner;
use durable::{BoxError, Branch, DurableContext, Options, ReplayFilterLayer, WireError};
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Clone)]
struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Ok(mut inner) = self.0.lock() {
            inner.extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for CaptureWriter {
    type Writer = CaptureWriter;

    fn make_writer(&self) -> Self::Writer {
        self.clone()
    }
}

type Captured = (
    Arc<Mutex<Vec<u8>>>,
    Arc<Mutex<Vec<u8>>>,
    tracing::subscriber::DefaultGuard,
);

/// Installs a subscriber that keeps the records the replay filter lets
/// through and every record.
fn capture() -> Captured {
    let filtered = Arc::new(Mutex::new(Vec::new()));
    let all = Arc::new(Mutex::new(Vec::new()));
    let filtered_layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(CaptureWriter(Arc::clone(&filtered)))
        .with_filter(ReplayFilterLayer::new());
    let all_layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(CaptureWriter(Arc::clone(&all)));
    let subscriber = tracing_subscriber::registry()
        .with(filtered_layer)
        .with(all_layer);
    let guard = test_tracing::install_test_subscriber(subscriber);
    (filtered, all, guard)
}

fn text(buffer: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&buffer.lock().expect("not poisoned")).to_string()
}

#[derive(Clone, Default)]
struct Hooks {
    events: Arc<Mutex<Vec<String>>>,
    invocations: Arc<AtomicUsize>,
}

struct Instance {
    invocation: usize,
    events: Arc<Mutex<Vec<String>>>,
}

fn record(events: &Arc<Mutex<Vec<String>>>, invocation: usize, hook: &str, info: &OperationInfo) {
    if info.name() == Some("flat-map") || info.name() == Some("flat-parallel") {
        events.lock().expect("not poisoned").push(format!(
            "inv={invocation} hook={hook} replay={} status={:?}",
            info.is_replay(),
            info.status(),
        ));
    }
}

impl PluginFactory for Hooks {
    fn create_plugin(&self, _info: &InvocationInfo) -> Result<Option<Box<dyn Plugin>>, BoxError> {
        let invocation = self.invocations.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(Some(Box::new(Instance {
            invocation,
            events: Arc::clone(&self.events),
        })))
    }
}

impl Plugin for Instance {
    fn on_operation_start(&self, info: &OperationInfo) -> HookWork {
        record(&self.events, self.invocation, "start", info);
        Ok(None)
    }

    fn on_operation_end(&self, info: &OperationInfo) -> HookWork {
        record(&self.events, self.invocation, "end", info);
        Ok(None)
    }

    fn on_user_function_start(&self, info: &OperationInfo) -> HookWork {
        record(&self.events, self.invocation, "fn-start", info);
        Ok(None)
    }

    fn on_user_function_end(
        &self,
        info: &OperationInfo,
        _outcome: Result<(), &WireError>,
    ) -> HookWork {
        record(&self.events, self.invocation, "fn-end", info);
        Ok(None)
    }
}

fn nested(
    child: DurableContext,
    remaining: usize,
) -> Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send>> {
    Box::pin(async move {
        if remaining == 1 {
            child
                .step(|_| async { Ok(1_u32) })
                .name("leaf-step")
                .await?;
        } else {
            child
                .run_in_child_context(move |grand| nested(grand, remaining - 1))
                .name("virtual-inner")
                .virtual_context()
                .await?;
        }
        Ok(())
    })
}

async fn run_nested_virtual(
    depth: usize,
) -> (Vec<Vec<(&'static str, bool)>>, usize, String, String) {
    let (filtered, all, _guard) = capture();
    let flags = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&flags);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                async move {
                    let mut invocation = vec![("root-entry", ctx.is_replaying())];
                    tracing::info!("nv-root-entry");
                    ctx.run_in_child_context(move |child| nested(child, depth))
                        .name("virtual-outer")
                        .virtual_context()
                        .await?;
                    invocation.push(("after-virtual", ctx.is_replaying()));
                    tracing::info!("nv-after-virtual");
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    sink.lock().expect("not poisoned").push(invocation);
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    (
        flags.lock().expect("not poisoned").clone(),
        result.invocation_count(),
        text(&filtered),
        text(&all),
    )
}

#[tokio::test]
async fn nested_virtual_children_keep_native_replay_mode() {
    for depth in [2usize, 3] {
        let (flags, invocations, filtered, all) = run_nested_virtual(depth).await;
        assert_eq!(invocations, 2, "depth {depth}");
        assert_eq!(
            flags,
            [vec![("root-entry", false), ("after-virtual", true)]],
            "depth {depth}"
        );
        assert_eq!(
            filtered.matches("nv-root-entry").count(),
            2,
            "depth {depth}"
        );
        assert_eq!(
            filtered.matches("nv-after-virtual").count(),
            1,
            "depth {depth}"
        );
        assert_eq!(all.matches("execution_started").count(), 2, "depth {depth}");
        assert_eq!(all.matches("execution_resumed").count(), 0, "depth {depth}");
    }
}

async fn run_flat_map(
    items: usize,
    virtual_in_item: bool,
) -> (Vec<Vec<(&'static str, bool)>>, usize, Vec<String>) {
    let hooks = Hooks::default();
    let events = Arc::clone(&hooks.events);
    let root_flags = Arc::new(Mutex::new(Vec::new()));
    let root_sink = Arc::clone(&root_flags);
    let options = Options::builder().plugin(hooks).build().expect("valid");
    let result = LocalRunner::new()
        .options(options)
        .run(
            move |(): (), ctx: DurableContext| {
                let root_sink = Arc::clone(&root_sink);
                async move {
                    let mut invocation = vec![("root-entry", ctx.is_replaying())];
                    ctx.map(
                        (0..items)
                            .map(|n| u32::try_from(n).expect("1000 fits u32"))
                            .collect::<Vec<_>>(),
                        move |child, n, _i| async move {
                            if virtual_in_item {
                                child
                                    .run_in_child_context(move |grand| async move {
                                        grand
                                            .step(move |_| async move { Ok(n + 1) })
                                            .name("virtual-leaf")
                                            .await?;
                                        Ok::<_, BoxError>(())
                                    })
                                    .name("item-virtual")
                                    .virtual_context()
                                    .await?;
                            } else {
                                child
                                    .step(move |_| async move { Ok(n + 1) })
                                    .name("flat-inner")
                                    .await?;
                            }
                            child.wait(Duration::from_secs(1)).name("item-wait").await?;
                            Ok::<_, BoxError>(())
                        },
                    )
                    .nesting(NestingMode::Flat)
                    .name("flat-map")
                    .await?;
                    invocation.push(("after-map", ctx.is_replaying()));
                    root_sink.lock().expect("not poisoned").push(invocation);
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    (
        root_flags.lock().expect("not poisoned").clone(),
        result.invocation_count(),
        events.lock().expect("not poisoned").clone(),
    )
}

fn assert_flat_container_hooks(events: &[String], shape: &str) {
    let expected = [
        "inv=1 hook=start replay=false",
        "inv=1 hook=fn-start replay=false",
        "inv=2 hook=start replay=true",
        "inv=2 hook=fn-start replay=false",
        "inv=2 hook=fn-end replay=false",
        "inv=2 hook=end replay=false",
    ];
    assert_eq!(events.len(), expected.len(), "{shape}: {events:#?}");
    for (event, prefix) in events.iter().zip(expected) {
        assert!(
            event.starts_with(prefix),
            "{shape}: expected {prefix:?}, got {event:?}"
        );
    }
}

#[tokio::test]
async fn suspended_flat_map_keeps_native_replay_mode() {
    let (root_flags, invocations, events) = run_flat_map(1000, false).await;
    assert_eq!(invocations, 2);
    assert_eq!(
        root_flags,
        [vec![("root-entry", true), ("after-map", false)]]
    );
    assert_flat_container_hooks(&events, "flat map with 1000 items");
}

#[tokio::test]
async fn flat_item_with_virtual_child_keeps_native_replay_mode() {
    let (root_flags, invocations, events) = run_flat_map(1, true).await;
    assert_eq!(invocations, 2);
    assert_eq!(
        root_flags,
        [vec![("root-entry", true), ("after-map", false)]]
    );
    assert_flat_container_hooks(&events, "flat item with a virtual child");
}

#[tokio::test]
async fn flat_parallel_keeps_native_replay_mode() {
    let hooks = Hooks::default();
    let events = Arc::clone(&hooks.events);
    let options = Options::builder().plugin(hooks).build().expect("valid");
    let result = LocalRunner::new()
        .options(options)
        .run(
            move |(): (), ctx: DurableContext| async move {
                let branches = (0..1000_u32)
                    .map(|n| {
                        Branch::new(format!("b{n}"), move |child| async move {
                            child
                                .step(move |_| async move { Ok(n) })
                                .name("flat-inner")
                                .await?;
                            child.wait(Duration::from_secs(1)).name("item-wait").await?;
                            Ok::<_, BoxError>(())
                        })
                    })
                    .collect::<Vec<_>>();
                ctx.parallel(branches)
                    .nesting(NestingMode::Flat)
                    .name("flat-parallel")
                    .await?;
                Ok::<_, BoxError>(())
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2);
    let events = events.lock().expect("not poisoned").clone();
    assert_flat_container_hooks(&events, "flat parallel with 1000 branches");
}
