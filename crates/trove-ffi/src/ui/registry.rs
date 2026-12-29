//! Factory-level single-root coordinator ownership state machine.
//!
//! Enforces strictly one live coordinator root per open workspace instance via an explicit
//! lifecycle state machine:
//! `Idle -> Opening(instance_id) -> Active(instance_id, Weak<H>) -> Closing(instance_id) -> Closed`.
//!
//! Concurrent `open_coordinator` calls while `Opening`, `Active`, or `Closing` fail closed
//! with [`UiFfiError::FailedPrecondition`]. Mid-init failures automatically roll back the
//! `Opening` reservation via RAII [`CoordinatorOpenGuard`] after draining any partially
//! created resources, and a new root cannot open until the prior root reaches `Closed`.

use super::{ClosableSession, UiFfiError};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

/// Retained drain endpoints plus live fallback hooks collected during app shutdown.
pub(crate) type ShutdownDrains<H> = (
    Vec<Arc<dyn ClosableSession>>,
    Vec<(CoordinatorCloseHook<H>, Arc<H>)>,
);

/// Publicly inspectable phase of a workspace instance's single coordinator root slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoordinatorRootPhase {
    Idle,
    Opening { instance_id: String },
    Active { instance_id: String },
    Closing { instance_id: String },
    Closed { last_instance_id: Option<String> },
}

enum RootSlot<H> {
    Idle,
    Opening {
        instance_id: Arc<str>,
        /// Preserves whether the slot was `Idle` (`None`) or `Closed { last_instance_id }`
        /// (`Some(last_instance_id)`) so mid-init rollback restores the exact prior state.
        previous_closed: Option<Option<Arc<str>>>,
    },
    Active {
        instance_id: Arc<str>,
        handle: Weak<H>,
        drain: Option<Arc<dyn ClosableSession>>,
    },
    Closing {
        instance_id: Arc<str>,
        handle: Weak<H>,
        drain: Option<Arc<dyn ClosableSession>>,
    },
    Closed {
        last_instance_id: Option<Arc<str>>,
    },
}

impl<H> RootSlot<H> {
    fn phase(&self) -> CoordinatorRootPhase {
        match self {
            Self::Idle => CoordinatorRootPhase::Idle,
            Self::Opening { instance_id, .. } => CoordinatorRootPhase::Opening {
                instance_id: instance_id.to_string(),
            },
            Self::Active { instance_id, .. } => CoordinatorRootPhase::Active {
                instance_id: instance_id.to_string(),
            },
            Self::Closing { instance_id, .. } => CoordinatorRootPhase::Closing {
                instance_id: instance_id.to_string(),
            },
            Self::Closed { last_instance_id } => CoordinatorRootPhase::Closed {
                last_instance_id: last_instance_id.as_deref().map(str::to_owned),
            },
        }
    }
}

/// Per-workspace-instance single-root coordinator ownership registry.
///
/// Strictly a leaf lock (never calls external callbacks or awaits while holding its mutex).
pub struct CoordinatorRootRegistry<H> {
    slots: Mutex<BTreeMap<String, RootSlot<H>>>,
}

impl<H> Default for CoordinatorRootRegistry<H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<H> CoordinatorRootRegistry<H> {
    pub fn new() -> Self {
        Self {
            slots: Mutex::new(BTreeMap::new()),
        }
    }

    /// Inspect the current lifecycle phase for `workspace_key`.
    pub fn phase(&self, workspace_key: &str) -> CoordinatorRootPhase {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots
            .get(workspace_key)
            .map(RootSlot::phase)
            .unwrap_or(CoordinatorRootPhase::Idle)
    }

    /// Attempt to transition `workspace_key` from `Idle` or `Closed` into `Opening(new_uuidv7)`.
    ///
    /// Strictly rejects concurrent opens while `Opening`, `Active`, or `Closing` with
    /// [`UiFfiError::FailedPrecondition`]. Dropping the returned [`CoordinatorOpenGuard`]
    /// without calling [`CoordinatorOpenGuard::activate`] rolls the slot back cleanly.
    pub fn begin_open(
        self: &Arc<Self>,
        workspace_key: impl Into<String>,
    ) -> Result<CoordinatorOpenGuard<H>, UiFfiError> {
        let workspace_key = workspace_key.into();
        if workspace_key.trim().is_empty() {
            return Err(UiFfiError::invalid_input("workspace_key must be non-empty"));
        }
        let instance_id: Arc<str> = uuid::Uuid::now_v7().to_string().into();
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let previous_closed = match slots.get(&workspace_key) {
            None | Some(RootSlot::Idle) => None,
            Some(RootSlot::Closed { last_instance_id }) => Some(last_instance_id.clone()),
            Some(RootSlot::Opening { .. }) => {
                return Err(UiFfiError::FailedPrecondition {
                    message: "workspace coordinator root is already opening".into(),
                });
            }
            Some(RootSlot::Active { .. }) => {
                return Err(UiFfiError::FailedPrecondition {
                    message: "workspace already has an active coordinator root".into(),
                });
            }
            Some(RootSlot::Closing { .. }) => {
                return Err(UiFfiError::FailedPrecondition {
                    message: "workspace coordinator root is closing; wait for close to complete before reopening".into(),
                });
            }
        };
        slots.insert(
            workspace_key.clone(),
            RootSlot::Opening {
                instance_id: Arc::clone(&instance_id),
                previous_closed,
            },
        );
        Ok(CoordinatorOpenGuard {
            registry: Arc::clone(self),
            workspace_key,
            instance_id,
            armed: true,
        })
    }

    /// Transition `Active(instance_id) -> Closing(instance_id)`.
    ///
    /// Idempotent when already in `Closing(instance_id)`. Rejects mismatched `instance_id`
    /// or non-active phases with [`UiFfiError::FailedPrecondition`].
    pub fn register_closing(
        &self,
        workspace_key: &str,
        instance_id: &str,
    ) -> Result<(), UiFfiError> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = slots.get_mut(workspace_key) else {
            return Err(UiFfiError::FailedPrecondition {
                message: format!("no coordinator root registered for workspace `{workspace_key}`"),
            });
        };
        match slot {
            RootSlot::Active {
                instance_id: cur,
                handle,
                drain,
            } if cur.as_ref() == instance_id => {
                let id = Arc::clone(cur);
                let weak = handle.clone();
                let retained_drain = drain.clone();
                *slot = RootSlot::Closing {
                    instance_id: id,
                    handle: weak,
                    drain: retained_drain,
                };
                Ok(())
            }
            RootSlot::Closing {
                instance_id: cur, ..
            } if cur.as_ref() == instance_id => Ok(()),
            _ => Err(UiFfiError::FailedPrecondition {
                message: format!(
                    "cannot transition coordinator root `{instance_id}` to Closing from {:?}",
                    slot.phase()
                ),
            }),
        }
    }

    /// Transition `Closing(instance_id) -> Closed { last_instance_id: Some(instance_id) }`.
    ///
    /// Idempotent when already `Closed` for `instance_id`. Strictly requires `register_closing`
    /// to have transitioned the root into `Closing` first, guaranteeing a new root cannot open
    /// until `CloseBarrier` finishes.
    pub fn mark_closed(&self, workspace_key: &str, instance_id: &str) -> Result<(), UiFfiError> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = slots.get_mut(workspace_key) else {
            return Err(UiFfiError::FailedPrecondition {
                message: format!("no coordinator root registered for workspace `{workspace_key}`"),
            });
        };
        match slot {
            RootSlot::Closing {
                instance_id: cur, ..
            } if cur.as_ref() == instance_id => {
                let id = Arc::clone(cur);
                *slot = RootSlot::Closed {
                    last_instance_id: Some(id),
                };
                Ok(())
            }
            RootSlot::Closed {
                last_instance_id: Some(cur),
            } if cur.as_ref() == instance_id => Ok(()),
            _ => Err(UiFfiError::FailedPrecondition {
                message: format!(
                    "cannot mark coordinator root `{instance_id}` Closed from {:?}",
                    slot.phase()
                ),
            }),
        }
    }

    /// Return the live active handle and its `instance_id` for `workspace_key`, if `Active`.
    pub fn active_handle(&self, workspace_key: &str) -> Option<(Arc<str>, Arc<H>)> {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        match slots.get(workspace_key) {
            Some(RootSlot::Active {
                instance_id,
                handle,
                ..
            }) => handle.upgrade().map(|h| (Arc::clone(instance_id), h)),
            _ => None,
        }
    }

    /// Return the close hook and live handle for `workspace_key` when currently `Active`.
    pub fn active_hook(
        self: &Arc<Self>,
        workspace_key: &str,
    ) -> Option<(CoordinatorCloseHook<H>, Arc<H>)> {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        match slots.get(workspace_key) {
            Some(RootSlot::Active {
                instance_id,
                handle,
                ..
            }) => handle.upgrade().map(|h| {
                (
                    CoordinatorCloseHook {
                        registry: Arc::clone(self),
                        workspace_key: workspace_key.to_owned(),
                        instance_id: Arc::clone(instance_id),
                    },
                    h,
                )
            }),
            _ => None,
        }
    }

    /// Return close hooks and live handles for every workspace root currently in `Active`.
    pub fn all_active_hooks(self: &Arc<Self>) -> Vec<(CoordinatorCloseHook<H>, Arc<H>)> {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for (key, slot) in slots.iter() {
            if let RootSlot::Active {
                instance_id,
                handle,
                ..
            } = slot
                && let Some(upgraded) = handle.upgrade()
            {
                out.push((
                    CoordinatorCloseHook {
                        registry: Arc::clone(self),
                        workspace_key: key.clone(),
                        instance_id: Arc::clone(instance_id),
                    },
                    upgraded,
                ));
            }
        }
        out
    }

    /// Return close hooks and live handles for every root in `Active` OR `Closing` so app-wide
    /// shutdown awaits every in-flight `CloseBarrier` to completion before returning.
    ///
    /// NEVER transitions a slot with a retained `drain` endpoint directly to `Closed` just
    /// because `Weak<H>` failed to upgrade — use [`Self::take_closing_or_active_drains_for_shutdown`]
    /// to join retained drain endpoints when the outer handle was dropped without calling `.close()`.
    pub fn take_closing_or_active_hooks_for_shutdown(
        self: &Arc<Self>,
    ) -> Vec<(CoordinatorCloseHook<H>, Arc<H>)> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for (key, slot) in slots.iter_mut() {
            match slot {
                RootSlot::Active {
                    instance_id,
                    handle,
                    drain,
                }
                | RootSlot::Closing {
                    instance_id,
                    handle,
                    drain,
                } => {
                    if let Some(upgraded) = handle.upgrade() {
                        out.push((
                            CoordinatorCloseHook {
                                registry: Arc::clone(self),
                                workspace_key: key.clone(),
                                instance_id: Arc::clone(instance_id),
                            },
                            upgraded,
                        ));
                    } else if drain.is_none() {
                        let id = Arc::clone(instance_id);
                        *slot = RootSlot::Closed {
                            last_instance_id: Some(id),
                        };
                    }
                }
                _ => {}
            }
        }
        out
    }

    /// Collect retained drain endpoints (or live handles if no separate drain endpoint was attached)
    /// for EVERY `Active` or `Closing` slot so `TroveUiApp::close()` joins every shared
    /// `close_once` barrier even if the caller dropped `TroveUiCoordinatorHandle` without `.close()`.
    pub(crate) fn take_closing_or_active_drains_for_shutdown(
        self: &Arc<Self>,
    ) -> ShutdownDrains<H> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let mut drains = Vec::new();
        let mut hooks_without_drain = Vec::new();
        for (key, slot) in slots.iter_mut() {
            match slot {
                RootSlot::Active {
                    instance_id,
                    handle,
                    drain,
                }
                | RootSlot::Closing {
                    instance_id,
                    handle,
                    drain,
                } => {
                    if let Some(retained) = drain.as_ref() {
                        drains.push(Arc::clone(retained));
                    } else if let Some(upgraded) = handle.upgrade() {
                        hooks_without_drain.push((
                            CoordinatorCloseHook {
                                registry: Arc::clone(self),
                                workspace_key: key.clone(),
                                instance_id: Arc::clone(instance_id),
                            },
                            upgraded,
                        ));
                    } else {
                        let id = Arc::clone(instance_id);
                        *slot = RootSlot::Closed {
                            last_instance_id: Some(id),
                        };
                    }
                }
                _ => {}
            }
        }
        (drains, hooks_without_drain)
    }

    fn rollback_opening(&self, workspace_key: &str, expected_instance_id: &str) {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let should_restore = matches!(
            slots.get(workspace_key),
            Some(RootSlot::Opening { instance_id, .. })
                if instance_id.as_ref() == expected_instance_id
        );
        if !should_restore {
            return;
        }
        if let Some(RootSlot::Opening {
            previous_closed, ..
        }) = slots.remove(workspace_key)
        {
            match previous_closed {
                Some(last_instance_id) => {
                    slots.insert(
                        workspace_key.to_owned(),
                        RootSlot::Closed { last_instance_id },
                    );
                }
                None => {
                    slots.insert(workspace_key.to_owned(), RootSlot::Idle);
                }
            }
        }
    }

    fn activate_opening(
        self: &Arc<Self>,
        workspace_key: &str,
        expected_instance_id: &str,
        handle: &Arc<H>,
        drain: Option<Arc<dyn ClosableSession>>,
    ) -> Result<CoordinatorCloseHook<H>, UiFfiError> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = slots.get_mut(workspace_key) else {
            return Err(UiFfiError::Closed);
        };
        match slot {
            RootSlot::Opening { instance_id, .. }
                if instance_id.as_ref() == expected_instance_id =>
            {
                let id = Arc::clone(instance_id);
                *slot = RootSlot::Active {
                    instance_id: Arc::clone(&id),
                    handle: Arc::downgrade(handle),
                    drain,
                };
                Ok(CoordinatorCloseHook {
                    registry: Arc::clone(self),
                    workspace_key: workspace_key.to_owned(),
                    instance_id: id,
                })
            }
            _ => Err(UiFfiError::FailedPrecondition {
                message: format!(
                    "coordinator opening reservation `{expected_instance_id}` is no longer active"
                ),
            }),
        }
    }
}

/// RAII reservation held during `open_coordinator` initialization (`Opening` phase).
///
/// Automatically rolls back the slot to its prior `Idle` or `Closed` phase if dropped
/// before [`Self::activate`] succeeds (mid-init error, cancellation, or panic).
pub struct CoordinatorOpenGuard<H> {
    registry: Arc<CoordinatorRootRegistry<H>>,
    workspace_key: String,
    instance_id: Arc<str>,
    armed: bool,
}

impl<H> CoordinatorOpenGuard<H> {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn workspace_key(&self) -> &str {
        &self.workspace_key
    }

    /// Promote `Opening(instance_id) -> Active(instance_id, Weak<H>)` and disarm rollback.
    ///
    /// On failure, returns `(self, err)` with rollback still armed so the caller can drain
    /// partially initialized resources before rolling back.
    pub fn activate(
        mut self,
        handle: &Arc<H>,
    ) -> Result<CoordinatorCloseHook<H>, (Self, UiFfiError)> {
        match self
            .registry
            .activate_opening(&self.workspace_key, &self.instance_id, handle, None)
        {
            Ok(hook) => {
                self.armed = false;
                Ok(hook)
            }
            Err(err) => Err((self, err)),
        }
    }

    /// Promote `Opening(instance_id) -> Active(instance_id, Weak<H>, Some(drain))` and disarm
    /// rollback, retaining an independently owned drain endpoint until `mark_closed` completes.
    pub(crate) fn activate_with_drain(
        mut self,
        handle: &Arc<H>,
        drain: Arc<dyn ClosableSession>,
    ) -> Result<CoordinatorCloseHook<H>, (Self, UiFfiError)> {
        match self.registry.activate_opening(
            &self.workspace_key,
            &self.instance_id,
            handle,
            Some(drain),
        ) {
            Ok(hook) => {
                self.armed = false;
                Ok(hook)
            }
            Err(err) => Err((self, err)),
        }
    }

    /// Explicitly roll back `Opening(instance_id)` immediately (also performed automatically
    /// on `Drop` if not activated).
    pub fn rollback(mut self) {
        if self.armed {
            self.armed = false;
            self.registry
                .rollback_opening(&self.workspace_key, &self.instance_id);
        }
    }
}

impl<H> std::fmt::Debug for CoordinatorOpenGuard<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoordinatorOpenGuard")
            .field("workspace_key", &self.workspace_key)
            .field("instance_id", &self.instance_id)
            .field("armed", &self.armed)
            .finish()
    }
}

impl<H> Drop for CoordinatorOpenGuard<H> {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            self.registry
                .rollback_opening(&self.workspace_key, &self.instance_id);
        }
    }
}

/// Lifecycle hook passed to `TroveUiCoordinatorHandle::close()` (and `TroveUiApp::close()`)
/// to drive the strict `Active -> Closing -> Closed` transition around `CloseBarrier`.
pub struct CoordinatorCloseHook<H> {
    registry: Arc<CoordinatorRootRegistry<H>>,
    workspace_key: String,
    instance_id: Arc<str>,
}

impl<H> std::fmt::Debug for CoordinatorCloseHook<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoordinatorCloseHook")
            .field("workspace_key", &self.workspace_key)
            .field("instance_id", &self.instance_id)
            .finish()
    }
}

impl<H> Clone for CoordinatorCloseHook<H> {
    fn clone(&self) -> Self {
        Self {
            registry: Arc::clone(&self.registry),
            workspace_key: self.workspace_key.clone(),
            instance_id: Arc::clone(&self.instance_id),
        }
    }
}

impl<H> CoordinatorCloseHook<H> {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn workspace_key(&self) -> &str {
        &self.workspace_key
    }

    /// Mark the coordinator root as `Closing` before awaiting `CloseBarrier`.
    pub fn register_closing(&self) -> Result<(), UiFfiError> {
        self.registry
            .register_closing(&self.workspace_key, &self.instance_id)
    }

    /// Mark the coordinator root as `Closed` only after `CloseBarrier` finishes.
    pub fn mark_closed(&self) -> Result<(), UiFfiError> {
        self.registry
            .mark_closed(&self.workspace_key, &self.instance_id)
    }

    pub fn phase(&self) -> CoordinatorRootPhase {
        self.registry.phase(&self.workspace_key)
    }
}
