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

use std::pin::pin;
use std::sync::Arc;
use std::sync::Barrier;
use std::task::Poll;
use std::thread;

use asyncband::blocking::FutureExt;
use asyncband::signal;
use tests_integration::WakeCounter;
use tests_integration::poll_once;
use tests_integration::poll_with;

#[test]
fn trigger_before_wait_is_observed() {
    let (trigger, signal) = signal::new();
    trigger.trigger();

    assert!(signal.is_triggered());
    assert_eq!(poll_once(pin!(signal.wait())), Poll::Ready(()));
}

#[test]
fn trigger_wakes_all_observers_and_late_waiters() {
    let (trigger, signal) = signal::new();
    let (waker, wakes) = WakeCounter::new();
    let mut first = pin!(signal.wait());
    let mut second = pin!(signal.wait());
    assert!(poll_with(first.as_mut(), &waker).is_pending());
    assert!(poll_with(second.as_mut(), &waker).is_pending());

    trigger.trigger();

    assert_eq!(wakes.count(), 2);
    assert!(poll_with(first.as_mut(), &waker).is_ready());
    assert!(poll_with(second.as_mut(), &waker).is_ready());
    assert_eq!(poll_once(pin!(signal.wait())), Poll::Ready(()));
}

#[test]
fn trigger_is_idempotent_across_clones() {
    let (trigger, signal) = signal::new();
    let clone = trigger.clone();

    trigger.trigger();
    clone.trigger();
    trigger.trigger();

    assert!(signal.is_triggered());
    assert!(trigger.is_triggered());
    assert_eq!(poll_once(pin!(signal.wait())), Poll::Ready(()));
}

#[test]
fn dropping_trigger_without_signal_leaves_wait_pending() {
    let (trigger, signal) = signal::new();
    drop(trigger);

    assert!(!signal.is_triggered());
    let mut wait = pin!(signal.wait());
    assert_eq!(poll_once(wait.as_mut()), Poll::Pending);
}

#[test]
fn drop_guard_triggers_on_drop_and_disarm_prevents_it() {
    let (trigger, signal) = signal::new();
    let guard = trigger.drop_guard();
    assert!(guard.is_armed());
    drop(guard);
    assert!(signal.is_triggered());

    let (trigger, signal) = signal::new();
    let guard = trigger.drop_guard();
    guard.disarm();
    assert!(!signal.is_triggered());
}

#[test]
fn cancelled_wait_releases_its_waker() {
    let (_trigger, signal) = signal::new();
    let (waker, wakes) = WakeCounter::new();
    let baseline = Arc::strong_count(&wakes);
    let mut wait = Box::pin(signal.wait());
    assert!(poll_with(wait.as_mut(), &waker).is_pending());
    assert_eq!(Arc::strong_count(&wakes), baseline + 1);

    drop(wait);
    assert_eq!(Arc::strong_count(&wakes), baseline);
}

#[test]
fn owned_wait_survives_without_signal_handle() {
    let (trigger, signal) = signal::new();
    let mut wait = pin!(signal.wait_owned());
    assert_eq!(poll_once(wait.as_mut()), Poll::Pending);

    trigger.trigger();
    assert_eq!(poll_once(wait.as_mut()), Poll::Ready(()));
}

#[test]
fn wait_racing_with_trigger_wakes_the_waiter() {
    let rounds = if cfg!(miri) { 8 } else { 64 };
    for _ in 0..rounds {
        let (trigger, signal) = signal::new();
        let barrier = Barrier::new(2);
        thread::scope(|scope| {
            let barrier = &barrier;
            let waiter = scope.spawn(move || {
                barrier.wait();
                FutureExt::block_on(signal.wait());
            });
            barrier.wait();
            trigger.trigger();
            waiter.join().unwrap();
        });
    }
}
