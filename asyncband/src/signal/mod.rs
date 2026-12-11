// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Signal one irreversible event from a dedicated trigger to cloneable observers.
//!
//! [`new`] returns a [`Trigger`] that owns the signaling authority and a cloneable [`Signal`] that
//! observes the event. The first call to [`Trigger::trigger`] marks the signal permanently and
//! wakes every current wait; later calls have no effect, and waits created after the trigger
//! complete immediately. The signal has no payload and cannot be reset.
//!
//! Dropping a trigger does not signal. Use [`Trigger::drop_guard`] when destruction should signal,
//! or call [`Trigger::trigger`] explicitly.
//!
//! # Synchronization
//!
//! A successful trigger synchronizes with waits that observe the signaled state and with waits
//! created afterwards. Memory operations sequenced before [`Trigger::trigger`] are visible after
//! [`Signal::wait`] completes or [`Signal::is_triggered`] observes the signal.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use asyncband::signal;
//!
//! let (trigger, signal) = signal::new();
//! trigger.trigger();
//!
//! assert!(signal.is_triggered());
//! signal.wait().await;
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use crate::latch::Latch;

/// Creates a trigger and a paired signal.
///
/// The trigger owns the authority to signal, while the signal observes it and can be cloned for
/// any number of observers.
///
/// # Examples
///
/// ```
/// use asyncband::signal;
///
/// let (trigger, signal) = signal::new();
/// assert!(!signal.is_triggered());
/// trigger.trigger();
/// assert!(signal.is_triggered());
/// ```
pub fn new() -> (Trigger, Signal) {
    let latch = Arc::new(Latch::new(1));
    (
        Trigger {
            latch: Arc::clone(&latch),
        },
        Signal { latch },
    )
}

/// Triggers a paired [`Signal`].
///
/// Clones share the same signaling authority; the first trigger wins and later calls have no
/// effect. Dropping a trigger does not signal; use [`drop_guard`](Self::drop_guard) for that.
#[derive(Clone)]
pub struct Trigger {
    latch: Arc<Latch>,
}

impl fmt::Debug for Trigger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Trigger")
            .field("is_triggered", &self.is_triggered())
            .finish_non_exhaustive()
    }
}

impl Trigger {
    /// Signals every current observer and every future wait.
    ///
    /// The first call marks the signal permanently; repeated calls have no effect.
    #[inline]
    pub fn trigger(&self) {
        self.latch.count_down();
    }

    /// Returns whether the signal has been triggered.
    #[inline]
    pub fn is_triggered(&self) -> bool {
        self.latch.try_wait().is_ok()
    }

    /// Converts this trigger into a guard that triggers when dropped unless disarmed.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::signal;
    ///
    /// let (trigger, signal) = signal::new();
    /// let guard = trigger.drop_guard();
    /// drop(guard);
    /// assert!(signal.is_triggered());
    /// ```
    #[must_use = "the guard triggers the signal when dropped unless disarmed"]
    pub fn drop_guard(self) -> DropGuard {
        DropGuard {
            trigger: Some(self),
        }
    }
}

/// A cloneable observer of a [`Trigger`].
///
/// Observers can inspect the state synchronously or wait asynchronously. Waits are
/// cancellation-safe: dropping a pending wait unregisters only that wait and does not change the
/// signal or affect other observers.
#[derive(Clone)]
pub struct Signal {
    latch: Arc<Latch>,
}

impl fmt::Debug for Signal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Signal")
            .field("is_triggered", &self.is_triggered())
            .finish_non_exhaustive()
    }
}

impl Signal {
    /// Returns whether the signal has been triggered.
    #[inline]
    pub fn is_triggered(&self) -> bool {
        self.latch.try_wait().is_ok()
    }

    /// Waits until the signal is triggered.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait. It does not change the signal or
    /// affect other observers, and a later wait can still observe the signal.
    pub fn wait(&self) -> impl Future<Output = ()> + '_ {
        self.latch.wait()
    }

    /// Waits until the signal is triggered while owning this observer.
    ///
    /// The future keeps the shared signal state alive without borrowing the caller's handle.
    ///
    /// # Cancellation
    ///
    /// Cancellation has the same semantics as [`wait`](Self::wait) and releases the future's
    /// observer handle.
    pub fn wait_owned(self) -> impl Future<Output = ()> + 'static {
        self.latch.wait_owned()
    }
}

/// Triggers its paired observers when dropped unless disarmed.
#[must_use = "dropping the guard triggers the signal unless disarmed"]
pub struct DropGuard {
    trigger: Option<Trigger>,
}

impl fmt::Debug for DropGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DropGuard")
            .field("is_armed", &self.is_armed())
            .finish_non_exhaustive()
    }
}

impl DropGuard {
    /// Prevents the guard from triggering the signal when dropped.
    pub fn disarm(mut self) {
        self.trigger = None;
    }

    /// Returns whether the guard will trigger the signal when dropped.
    #[inline]
    pub fn is_armed(&self) -> bool {
        self.trigger.is_some()
    }
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if let Some(trigger) = self.trigger.take() {
            trigger.trigger();
        }
    }
}
