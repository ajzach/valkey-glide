// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

//! Kept in its own module so that `DispatchPermit::take` and
//! [`Admission::reserve`] are the only ways to get a permit, and so no permit
//! skips its checks.

use super::{Client, ClientWrapper, circuit_breaker_open};
use redis::RedisResult;
use redis::cluster_async::InflightSlot;
use std::time::{Duration, Instant};

/// The place of a request among the in-flight requests of a client, taken when its caller
/// made it ([`Client::enter_request`]), with the time at which it was taken.
///
/// A binding that hands its requests to tasks of a runtime takes it on the thread of the
/// caller, before the task exists. A request that waits for the first turn of its task
/// then counts for the limit of in-flight requests, and the wait counts for its timeout.
pub struct RequestEntry {
    slot: InflightSlot,
    entered: Instant,
}

impl RequestEntry {
    pub(super) fn new(slot: InflightSlot) -> Self {
        Self {
            slot,
            entered: Instant::now(),
        }
    }

    /// Called on the first turn of the task of the request: what it waited for that turn
    /// is fixed here, so that what the client does for the request from then on, such as
    /// connecting a lazy client, is not counted as a wait.
    pub(super) fn at_its_first_turn(self) -> EnteredRequest {
        EnteredRequest {
            slot: self.slot,
            waited: self.entered.elapsed(),
        }
    }
}

/// A request that took its place when its caller made it, on the first turn of its task:
/// its in-flight slot and how long it waited for that turn.
pub(super) struct EnteredRequest {
    slot: InflightSlot,
    waited: Duration,
}

/// The client and in-flight slot a command is sent with, held once the circuit
/// breaker and the in-flight limit have let it through.
pub(super) struct DispatchPermit {
    client: ClientWrapper,
    /// `None` once `attach_slot_to` (`rdma` feature only) has moved the slot
    /// onto a command.
    slot: Option<InflightSlot>,
    /// How long the request waited for the first turn of its task, if it took its place
    /// when its caller made it ([`Client::enter_request`]).
    waited: Option<Duration>,
}

/// A command the circuit breaker has let through, before it takes an in-flight
/// slot. A command answered locally, such as an intercepted pubsub command,
/// stops here and never uses a slot.
pub(super) struct Admission {
    client: ClientWrapper,
}

impl Admission {
    /// Initialize the client if needed, then check the circuit breaker.
    pub(super) async fn check(client: &Client) -> RedisResult<Self> {
        let wrapper = client.get_or_initialize_client().await?;

        // Reject immediately if circuit breaker is open.
        if !client.is_circuit_breaker_healthy() {
            return Err(circuit_breaker_open());
        }

        Ok(Self { client: wrapper })
    }

    /// [`check`](Self::check) without the circuit breaker, for the pool release
    /// reset only (see `Client::send_reset_command`).
    pub(super) async fn check_ignoring_breaker(client: &Client) -> RedisResult<Self> {
        Ok(Self {
            client: client.get_or_initialize_client().await?,
        })
    }

    /// Reserve an in-flight slot. `dispatch` decides who holds it: the request
    /// future itself for a standalone client, or the `Cmd` (as a shared
    /// `InflightRequestTracker`) for a cluster client, whose sub-commands outlive
    /// the future in the cluster event loop. This decouples user-facing timeout
    /// from internal pipeline cleanup.
    pub(super) fn reserve(self, client: &Client) -> RedisResult<DispatchPermit> {
        let slot = client
            .reserve_inflight_slot()
            .ok_or_else(|| client.inflight_requests_exhausted())?;
        Ok(DispatchPermit {
            client: self.client,
            slot: Some(slot),
            waited: None,
        })
    }

    /// The permit of a request that took its in-flight slot when its caller made it.
    pub(super) fn with_entry(self, request: EnteredRequest) -> DispatchPermit {
        DispatchPermit {
            client: self.client,
            slot: Some(request.slot),
            waited: Some(request.waited),
        }
    }
}

impl DispatchPermit {
    /// Check the circuit breaker and reserve an in-flight slot.
    #[cfg(any(feature = "rdma", test))]
    pub(super) async fn take(client: &Client) -> RedisResult<Self> {
        Admission::check(client).await?.reserve(client)
    }

    /// Move the slot onto `cmd` as a shared tracker, so it is held until the
    /// caller drops `cmd` rather than until `dispatch` returns. For a sender
    /// whose work on the command outlives the dispatch, such as an RDMA transfer
    /// that recalls its buffer after the reply or a revoke.
    #[cfg(feature = "rdma")]
    pub(super) fn attach_slot_to(&mut self, cmd: &mut redis::Cmd) {
        if let Some(slot) = self.slot.take() {
            cmd.set_inflight_tracker(redis::cluster_async::InflightRequestTracker::from_slot(
                slot,
            ));
        }
    }

    /// How long the request waited for the first turn of its task, if it took its place
    /// when its caller made it.
    pub(super) fn waited(&self) -> Option<Duration> {
        self.waited
    }

    /// The client, and the slot unless `attach_slot_to` (`rdma` feature only)
    /// already moved it onto the command.
    pub(super) fn into_parts(self) -> (ClientWrapper, Option<InflightSlot>) {
        (self.client, self.slot)
    }
}
