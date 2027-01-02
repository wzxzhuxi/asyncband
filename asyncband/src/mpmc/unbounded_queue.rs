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

use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::mutex::Mutex;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::segmented_queue::SegmentedQueue;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;
use crate::mpmc::RecvError;
use crate::mpmc::SendError;
use crate::mpmc::TryRecvError;

pub struct Shared<T> {
    state: Mutex<State<T>>,
}

/// Values, endpoint counts, receiver waiters and sender disconnection waiters share one lock.
struct State<T> {
    values: SegmentedQueue<T>,
    senders: usize,
    receivers: usize,
    recv_waiters: WaitList<RetryWaiter>,
    disconnect_waiters: Option<Box<WakerSet>>,
}

impl<T> State<T> {
    fn push(&mut self, value: T) -> Option<Waker> {
        self.values.push(value);
        self.recv_waiters.notify_one()
    }

    fn pop(&mut self, retired: &mut Option<VecDeque<T>>) -> Result<T, TryRecvError> {
        if let Some(value) = self.values.pop(retired) {
            Ok(value)
        } else if self.senders == 0 {
            Err(TryRecvError::Disconnected)
        } else {
            Err(TryRecvError::Empty)
        }
    }
}

impl<T> Shared<T> {
    pub fn unbounded() -> Self {
        Self {
            state: Mutex::new(State {
                values: SegmentedQueue::new(),
                senders: 1,
                receivers: 1,
                recv_waiters: WaitList::new(),
                disconnect_waiters: None,
            }),
        }
    }

    pub fn clone_sender(&self) {
        self.state.lock().senders += 1;
    }

    pub fn drop_sender(&self) {
        let mut waiters = {
            let mut state = self.state.lock();
            state.senders -= 1;
            if state.senders != 0 {
                return;
            }
            // Disconnection invalidates every receiver waiter ID. Move the storage out so both
            // notification and reclamation happen without holding the queue lock.
            mem::replace(&mut state.recv_waiters, WaitList::new())
        };
        while let Some(waker) = waiters.notify_one() {
            waker.wake();
        }
    }

    pub fn clone_receiver(&self) {
        self.state.lock().receivers += 1;
    }

    pub fn drop_receiver(&self) {
        let (discarded, disconnect_waiters) = {
            let mut state = self.state.lock();
            state.receivers -= 1;
            if state.receivers != 0 {
                return;
            }
            (
                mem::replace(&mut state.values, SegmentedQueue::new()),
                state.disconnect_waiters.take(),
            )
        };
        // Notify disconnect waiters before destroying buffered values, whose destructors may panic.
        if let Some(disconnect_waiters) = disconnect_waiters {
            disconnect_waiters.wake_all();
        }
        drop(discarded);
    }

    pub fn disconnected(&self) -> Disconnected<'_, T> {
        Disconnected {
            shared: self,
            token: None,
        }
    }

    pub fn poll_disconnected(
        &self,
        token: &mut Option<WakerToken>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        let mut state = self.state.lock();
        if state.receivers == 0 {
            *token = None;
            return Poll::Ready(());
        }
        let retired = state
            .disconnect_waiters
            .get_or_insert_default()
            .register(token, cx.waker());
        drop(state);
        drop(retired);
        Poll::Pending
    }

    pub fn cancel_disconnect_waiter(&self, token: WakerToken) {
        let mut state = self.state.lock();
        if state.receivers == 0 {
            return;
        }
        let retired = state
            .disconnect_waiters
            .as_mut()
            .map(|waiters| waiters.remove(token));
        drop(state);
        drop(retired);
    }

    pub fn has_senders(&self) -> bool {
        self.state.lock().senders != 0
    }

    pub fn has_receivers(&self) -> bool {
        self.state.lock().receivers != 0
    }

    pub fn is_empty(&self) -> bool {
        self.state.lock().values.is_empty()
    }

    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let waker = {
            let mut state = self.state.lock();
            if state.receivers == 0 {
                return Err(SendError::new(value));
            }
            state.push(value)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let mut storage = None;
        let value = self.state.lock().pop(&mut storage)?;
        drop(storage);
        Ok(value)
    }

    pub fn recv(&self) -> impl Future<Output = Result<T, RecvError>> {
        let mut recv = Recv {
            shared: self,
            waiter: None,
        };
        poll_fn(move |cx| recv.poll(cx))
    }
}

struct Recv<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Recv<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        let mut storage = None;
        let mut state = self.shared.state.lock();
        if state.senders == 0 {
            // Buffered values remain readable after the waiter storage has been detached.
            self.waiter = None;
        }
        let value = match state.pop(&mut storage) {
            Ok(value) => value,
            Err(TryRecvError::Disconnected) => return Poll::Ready(Err(RecvError::Disconnected)),
            Err(TryRecvError::Empty) => {
                let retired = state.recv_waiters.register(&mut self.waiter, cx.waker());
                drop(state);
                drop(retired);
                return Poll::Pending;
            }
        };
        let retired = self.waiter.take().map(|id| state.recv_waiters.remove(id));
        drop(state);
        drop(retired);
        drop(storage);
        Poll::Ready(Ok(value))
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else {
            return;
        };
        let (retired, waker) = {
            let mut state = self.shared.state.lock();
            if state.senders == 0 {
                return;
            }
            let retired = state.recv_waiters.remove(id);
            // Hand an unconsumed notification to the next receiver while a value still waits.
            let waker = if matches!(retired, RetryWaiter::Notified) && !state.values.is_empty() {
                state.recv_waiters.notify_one()
            } else {
                None
            };
            (retired, waker)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        drop(retired);
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Disconnected<'a, T> {
    shared: &'a Shared<T>,
    token: Option<WakerToken>,
}

impl<T> Future for Disconnected<'_, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        this.shared.poll_disconnected(&mut this.token, cx)
    }
}

impl<T> Drop for Disconnected<'_, T> {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.shared.cancel_disconnect_waiter(token);
        }
    }
}
