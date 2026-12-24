//! Pure R4 `CallFeature` + scoped out-of-lock revocation registry for Trove RPC
//! calls and cached subscriptions.
//!
//! Backed directly by `rust_state::Calls` and `rust_state::CallScope`, so
//! disconnecting, switching accounts/workspaces, or clamping/revoking node
//! capabilities revokes only affected in-flight calls and cached handles while
//! strictly dropping `RevokedResources` outside the mutex.

use rust_state::{
    CallChoice, CallError, CallFault, CallFeature, CallScope, CallStart, CallTicket, Calls,
    Completion, Context, Feature, Input, SendOutsideWasm, TaskId, reduce_call,
};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
};

/// Capability bitmask constants matching `trove_ui::connection::Capabilities`.
pub const CAP_LOCAL_LIBRARY: u64 = 1 << 0;
pub const CAP_LOCAL_MANAGEMENT: u64 = 1 << 1;
pub const CAP_REMOTE_MEDIA: u64 = 1 << 2;
pub const CAP_REMOTE_MANAGEMENT: u64 = 1 << 3;
pub const CAP_SEARCH_READY: u64 = 1 << 4;
pub const CAP_ALL: u64 = CAP_LOCAL_LIBRARY
    | CAP_LOCAL_MANAGEMENT
    | CAP_REMOTE_MEDIA
    | CAP_REMOTE_MANAGEMENT
    | CAP_SEARCH_READY;

/// Build a `CallScope` capability bitmask from individual boolean flags.
pub const fn capabilities_bitmask(
    local_library: bool,
    local_management: bool,
    remote_media: bool,
    remote_management: bool,
    search_ready: bool,
) -> u64 {
    (if local_library { CAP_LOCAL_LIBRARY } else { 0 })
        | (if local_management {
            CAP_LOCAL_MANAGEMENT
        } else {
            0
        })
        | (if remote_media { CAP_REMOTE_MEDIA } else { 0 })
        | (if remote_management {
            CAP_REMOTE_MANAGEMENT
        } else {
            0
        })
        | (if search_ready { CAP_SEARCH_READY } else { 0 })
}

/// Deterministic 64-bit source identifier derived from a node/account/workspace label.
pub fn scoped_source_id(label: &str) -> u64 {
    let hash = blake3::hash(label.as_bytes());
    let bytes = hash.as_bytes();
    u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

/// Pure intents admitted by [`ScopedCallRegistry`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopedCallIntent {
    Invoke { key: String },
    Withdraw { id: TaskId },
}

/// Pure `CallFeature` tracking keyed in-flight calls for [`rust_state::Calls`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScopedCallRegistry {
    active_by_key: BTreeMap<String, TaskId>,
}

impl ScopedCallRegistry {
    pub fn active_count(&self) -> usize {
        self.active_by_key.len()
    }
}

impl CallFeature for ScopedCallRegistry {
    fn start(
        &mut self,
        intent: &ScopedCallIntent,
        next: TaskId,
        _now_ms: u64,
    ) -> CallStart<Self::Work, Self::Fact> {
        let ScopedCallIntent::Invoke { key } = intent else {
            return CallStart::Invalid;
        };
        if let Some(&existing) = self.active_by_key.get(key) {
            CallStart::Decide(existing)
        } else {
            self.active_by_key.insert(key.clone(), next);
            CallStart::Run(key.clone())
        }
    }

    fn withdrawal(&self, intent: &ScopedCallIntent) -> Option<TaskId> {
        match intent {
            ScopedCallIntent::Withdraw { id } => Some(*id),
            ScopedCallIntent::Invoke { .. } => None,
        }
    }

    fn end(&mut self, input: &Input<ScopedCallIntent, ()>, _now_ms: u64) -> Option<TaskId> {
        match input {
            Input::Send(ScopedCallIntent::Withdraw { id }) => {
                self.active_by_key.retain(|_, active| active != id);
            }
            Input::Receive { id, .. } => {
                self.active_by_key.retain(|_, active| active != id);
            }
            _ => {}
        }
        None
    }
}

impl Feature for ScopedCallRegistry {
    const SCHEMA: &'static str = "trove.core.scoped_calls/v1";
    type Intent = ScopedCallIntent;
    type Reply = ();
    type Work = String;
    type ExpectedReply = ();
    type Fact = TaskId;
    type View = ();
    type Metric = ();

    fn expected(_: &String) {}

    fn accepts(&self, id: TaskId, _: &(), _: &()) -> bool {
        self.active_by_key.values().any(|&active| active == id)
    }

    fn view(&self) {}

    fn reduce(&mut self, input: &Input<ScopedCallIntent, ()>, cx: &mut Context<String, TaskId>) {
        reduce_call(self, input, cx);
    }
}

/// Summary of one scoped out-of-lock revocation sweep.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScopedRevocationSummary {
    pub revoked_tasks: Vec<TaskId>,
    pub revoked_subscriptions: Vec<u64>,
}

/// Thread-safe coordinator over `rust_state::Calls<ScopedCallRegistry, T, P>`
/// guaranteeing every displaced or revoked attachment is dropped strictly
/// **outside** the mutex lock.
pub struct ScopedCallHub<T, P = ()> {
    inner: Arc<Mutex<Calls<ScopedCallRegistry, T, P>>>,
}

impl<T, P> Clone for ScopedCallHub<T, P> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T, P> Default for ScopedCallHub<T, P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, P> ScopedCallHub<T, P> {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Calls::default())),
        }
    }

    pub fn is_idle(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_idle()
    }

    pub fn subscription_len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .subscription_len()
    }

    pub fn fault(&self) -> Option<CallFault> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).fault()
    }

    /// Cache a scoped subscription handle; any displaced previous handle is
    /// dropped strictly outside the mutex lock.
    pub fn cache_subscription(&self, key: u64, scope: CallScope, handle: P) {
        let replaced = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.cache_subscription(key, scope, handle)
        };
        drop(replaced);
    }

    /// Remove a cached subscription handle and drop it strictly outside the mutex lock.
    pub fn remove_subscription(&self, key: u64) -> bool {
        let removed = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove_subscription(key)
        };
        let existed = removed.is_some();
        drop(removed);
        existed
    }

    /// Start or join an in-flight scoped call. The returned future settles the
    /// call under lock and drops any detached private attachment outside lock.
    pub fn call_scoped<Fut>(
        &self,
        scope: CallScope,
        key: impl Into<String>,
        run: impl FnOnce(String) -> Fut + SendOutsideWasm + 'static,
        attachment: Option<P>,
    ) -> Result<CallTicket<'static, T>, CallError<()>>
    where
        T: Clone + SendOutsideWasm + rust_state::SyncOutsideWasm + 'static,
        P: SendOutsideWasm + 'static,
        Fut: Future<Output = T> + SendOutsideWasm + 'static,
    {
        let key = key.into();
        let hub = Arc::clone(&self.inner);
        let mut run_opt = Some(run);
        let mut report = Some(move |end: Completion<'_, T>| {
            let settlement = {
                let mut guard = hub.lock().unwrap_or_else(|e| e.into_inner());
                guard.settle(end, &mut |_| (), &|id| ScopedCallIntent::Withdraw { id })
            };
            // Drop any detached private handle strictly outside the mutex.
            drop(settlement);
        });
        let mut unused_attachment = attachment;
        let result = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            match guard.call_scoped(
                scope,
                ScopedCallIntent::Invoke { key },
                CallChoice::Join,
                &mut |_, work| {
                    let f = run_opt.take().expect("run called at most once");
                    f(work)
                },
                &mut report,
            ) {
                Ok(ticket) => {
                    if let Some(id) = ticket.id()
                        && matches!(ticket.kind, rust_state::CallKind::Run(_))
                        && let Some(att) = unused_attachment.take()
                        && let Err(returned) = guard.attach(id, att)
                    {
                        unused_attachment = Some(returned);
                    }
                    Ok(ticket)
                }
                Err(err) => Err(err),
            }
        };
        drop(unused_attachment);
        result
    }

    /// Revoke all in-flight calls & cached subscriptions matching `predicate`,
    /// cancelling waiters and dropping all detached handles strictly outside the lock.
    pub fn revoke_where(
        &self,
        predicate: impl Fn(CallScope) -> bool,
    ) -> Result<ScopedRevocationSummary, CallFault> {
        let (revoked_tasks, revoked_subscriptions) =
            Calls::revoke_with_mutex(&self.inner, predicate, &|id| ScopedCallIntent::Withdraw {
                id,
            })?;
        Ok(ScopedRevocationSummary {
            revoked_tasks,
            revoked_subscriptions,
        })
    }

    /// Revoke all entries for `source` (e.g. account switch or node disconnect).
    pub fn revoke_source(&self, source: u64) -> Result<ScopedRevocationSummary, CallFault> {
        self.revoke_where(|scope| scope.source == source)
    }

    /// Revoke all entries for `source` older than `min_generation` (route bump).
    pub fn revoke_stale_generation(
        &self,
        source: u64,
        min_generation: u64,
    ) -> Result<ScopedRevocationSummary, CallFault> {
        self.revoke_where(|scope| scope.source == source && scope.generation < min_generation)
    }

    /// Revoke all entries requiring any bit in `revoked_capability_mask` (capability clamp / de-auth).
    pub fn revoke_capability(
        &self,
        revoked_capability_mask: u64,
    ) -> Result<ScopedRevocationSummary, CallFault> {
        if revoked_capability_mask == 0 {
            return Ok(ScopedRevocationSummary::default());
        }
        self.revoke_where(|scope| (scope.capability & revoked_capability_mask) != 0)
    }

    /// Permanently retire the registry and drop all retained handles outside the lock.
    pub fn retire(&self) -> usize {
        let released = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.retire()
        };
        let count = released.len();
        drop(released);
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ReentrantGuard {
        hub: ScopedCallHub<u32, ReentrantGuard>,
        dropped: Arc<AtomicUsize>,
    }

    impl Drop for ReentrantGuard {
        fn drop(&mut self) {
            // Re-acquiring the hub mutex inside Drop MUST succeed with zero deadlock!
            let _ = self.hub.subscription_len();
            self.dropped.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[tokio::test]
    async fn scoped_revocation_drops_handles_outside_lock_and_isolates_unaffected_scopes() {
        let hub: ScopedCallHub<u32, ReentrantGuard> = ScopedCallHub::new();
        let dropped = Arc::new(AtomicUsize::new(0));

        let src_a = scoped_source_id("node-a");
        let src_b = scoped_source_id("node-b");

        let scope_a_mgmt = CallScope::with_capability(src_a, 1, CAP_REMOTE_MANAGEMENT);
        let scope_a_lib = CallScope::with_capability(src_a, 2, CAP_LOCAL_LIBRARY);
        let scope_b_mgmt = CallScope::with_capability(src_b, 1, CAP_REMOTE_MANAGEMENT);

        hub.cache_subscription(
            1,
            scope_a_mgmt,
            ReentrantGuard {
                hub: hub.clone(),
                dropped: Arc::clone(&dropped),
            },
        );
        hub.cache_subscription(
            2,
            scope_a_lib,
            ReentrantGuard {
                hub: hub.clone(),
                dropped: Arc::clone(&dropped),
            },
        );
        hub.cache_subscription(
            3,
            scope_b_mgmt,
            ReentrantGuard {
                hub: hub.clone(),
                dropped: Arc::clone(&dropped),
            },
        );

        let (_tx_a, rx_a) = tokio::sync::oneshot::channel::<u32>();
        let ticket_a = hub
            .call_scoped(
                scope_a_mgmt,
                "rpc:sub:list",
                move |_| async move { rx_a.await.unwrap_or(0) },
                Some(ReentrantGuard {
                    hub: hub.clone(),
                    dropped: Arc::clone(&dropped),
                }),
            )
            .expect("admit call a");

        // Mismatched capability cannot join the privileged in-flight call.
        let low_cap_scope = CallScope::with_capability(src_a, 1, CAP_LOCAL_LIBRARY);
        let err = hub
            .call_scoped(low_cap_scope, "rpc:sub:list", |_| async { 99 }, None)
            .err()
            .expect("capability mismatch rejected");
        assert!(matches!(err, CallError::Protocol(CallFault::ScopeMismatch)));

        // Revoking stale generation < 2 on src_a revokes call a + sub 1 (and drops both
        // ReentrantGuards cleanly outside lock!), leaving sub 2 (gen 2) and sub 3 (src_b) alive.
        let summary = hub.revoke_stale_generation(src_a, 2).expect("revoke stale");
        assert_eq!(summary.revoked_tasks.len(), 1);
        assert_eq!(summary.revoked_subscriptions, vec![1]);
        assert_eq!(dropped.load(Ordering::Acquire), 2);
        assert_eq!(hub.subscription_len(), 2);
        assert_eq!(ticket_a.wait.await, Err(CallFault::Revoked));

        // Revoking CAP_REMOTE_MANAGEMENT drops sub 3 (src_b), leaving local_library sub 2 intact!
        let cap_summary = hub
            .revoke_capability(CAP_REMOTE_MANAGEMENT)
            .expect("revoke capability");
        assert_eq!(cap_summary.revoked_subscriptions, vec![3]);
        assert_eq!(dropped.load(Ordering::Acquire), 3);
        assert_eq!(hub.subscription_len(), 1);

        // Final retire drops remaining sub 2 outside lock.
        assert_eq!(hub.retire(), 1);
        assert_eq!(dropped.load(Ordering::Acquire), 4);
    }

    #[tokio::test]
    async fn call_scoped_drops_unused_attachment_outside_lock_on_join_and_error() {
        let hub: ScopedCallHub<u32, ReentrantGuard> = ScopedCallHub::new();
        let dropped = Arc::new(AtomicUsize::new(0));
        let src = scoped_source_id("node-reentrant-join");
        let scope = CallScope::with_capability(src, 1, CAP_LOCAL_LIBRARY);

        let (tx, rx) = tokio::sync::oneshot::channel::<u32>();
        let first = hub
            .call_scoped(
                scope,
                "rpc:joinable",
                move |_| async move { rx.await.unwrap_or(0) },
                Some(ReentrantGuard {
                    hub: hub.clone(),
                    dropped: Arc::clone(&dropped),
                }),
            )
            .expect("admit first call");

        // Second caller joins the in-flight call (`CallKind::Join`): its unused attachment
        // MUST be dropped strictly AFTER releasing the hub mutex so a reentrant `Drop` never deadlocks.
        let joined = hub
            .call_scoped(
                scope,
                "rpc:joinable",
                |_| async { 99 },
                Some(ReentrantGuard {
                    hub: hub.clone(),
                    dropped: Arc::clone(&dropped),
                }),
            )
            .expect("join in-flight call");
        assert!(matches!(joined.kind, rust_state::CallKind::Join(_)));
        assert_eq!(
            dropped.load(Ordering::Acquire),
            1,
            "unused Join attachment must drop outside lock"
        );

        // Capability mismatch returns Err: its unused attachment MUST also drop strictly outside lock!
        let bad_scope = CallScope::with_capability(src, 1, CAP_REMOTE_MANAGEMENT);
        let err = hub
            .call_scoped(
                bad_scope,
                "rpc:joinable",
                |_| async { 0 },
                Some(ReentrantGuard {
                    hub: hub.clone(),
                    dropped: Arc::clone(&dropped),
                }),
            )
            .err()
            .expect("scope mismatch rejected");
        assert!(matches!(err, CallError::Protocol(CallFault::ScopeMismatch)));
        assert_eq!(
            dropped.load(Ordering::Acquire),
            2,
            "unused Err attachment must drop outside lock"
        );

        tx.send(7).unwrap();
        assert_eq!(first.wait.await, Ok(7));
        assert_eq!(joined.wait.await, Ok(7));
        assert_eq!(dropped.load(Ordering::Acquire), 3);
    }
}
