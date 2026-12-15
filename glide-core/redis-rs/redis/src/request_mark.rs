//! The mark of a request of a caller, by which the caller can give the request up.
//!
//! A language binding can return from a call before the reply has arrived: its caller's
//! deadline passed, or the caller cancelled. The request is then still on its way inside
//! the client, and whatever the caller does next may reach the server before it: a write
//! that the caller gave up on could be applied after a read that the caller made later, and
//! that read would have returned the value from before the write.
//!
//! To rule that out, the binding runs each request it may give up inside
//! [`RequestMark::scope`], and calls [`RequestMark::abandon`] before it returns to its
//! caller. From then on no connection writes anything of that request: what was already
//! written stays ahead of whatever is sent later on the same connection, and the rest is
//! answered with [`RequestMark::rejection`] instead of being sent. So a request that was
//! given up is never written after a request that its caller made later.
//!
//! The answer says that the request was not sent only if nothing of it was written. If a
//! part of it was, that part may have taken effect, and whoever still waits for the request
//! must not read that nothing happened: the caller of a client that was closed meanwhile
//! gave nothing up. The answer says so instead
//! ([`RequestMark::rejection_by_what_was_written`]).
//!
//! How a request that was written whole ends, once its own caller gave it up, depends on who
//! awaits its reply. A connection answers what it wrote with the reply of the server. So a
//! request that the task of its caller sent itself ends with that reply: in a cluster, a
//! command for one node whose connection was at hand
//! (`ClusterConnection::route_on_fast_path`). The driver of a cluster connection does not
//! wait for the reply of a request that its own caller gave up: a request that the driver
//! sent, or whose first attempt came back to it with an error, ends with
//! [`ABANDONED_AFTER_WRITING_ERROR`]. Neither says that the request was not sent.
//!
//! A part of a request is written when its connection queues it for the socket. A request
//! that is given up is dropped if the client has not yet queued it for writing on a
//! connection. What a connection already queued (up to 512 KiB) or handed to the socket is
//! still delivered, ahead of anything the caller sends later on that connection.
//!
//! The mark is not a field of a command: it is a value of the task that makes the request.
//! A cluster connection takes it when the task hands it a command or a pipeline, keeps it
//! with the request while its driver works on it, and puts it back in place whenever the
//! driver sends something for that request. A connection reads it where it sends.
//!
//! A request is over when the future that runs it ends ([`RequestMark::scope`]): it gave its
//! result, or whoever ran it stopped waiting, as a client does when a request takes longer
//! than its timeout. Nobody waits any more for what was not written of it by then, so no
//! connection writes that either, whether its caller gave the request up or not. A cluster
//! connection can still hold such a part: one that it handed to the connection of a node
//! whose socket takes nothing, or the part for a node that a command with partial results
//! stopped waiting for.
//!
//! What a client does for itself while it serves a request is not part of the request:
//! connecting, setting up and checking its connections, changing their password or their
//! database. That work runs under no mark ([`RequestMark::outside_of_a_request`]), so the
//! caller of the request cannot stop it half way by giving the request up.

use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::types::{ErrorKind, RedisError};

/// The detail of the error that answers a request that was not written because its caller
/// gave it up, or because its client gave up every request, as a client that is being
/// closed does ([`AbandonedRequests::abandon_all`]). It does not say which: the caller of
/// a request of a closed client gave nothing up. It also answers a part of a request that
/// was over before the part was written, which nobody waits for.
pub const ABANDONED_REQUEST_ERROR: &str =
    "it was given up, or its client was closed, before it was sent";

/// The detail of the error that answers a request that was given up, or whose client gave up
/// every request, after a part of it was written. It does not say that the request was not
/// sent. It says when the request ended, that what was written of it may have taken effect,
/// and that the rest of it is not sent.
///
/// Not every request that was given up after it was written gets it. It answers what is not
/// sent of such a request, and a request that the driver of a cluster connection holds when
/// its caller gives it up. A request that the task of its caller sent whole itself ends with
/// the reply of the server: see the text of the module.
pub const ABANDONED_AFTER_WRITING_ERROR: &str =
    "it was given up, or its client was closed, after it was sent, whole or in part: \
     what was sent may have taken effect, and the rest is not sent";

/// The requests of one client that their callers gave up on, by the id of each request.
///
/// Nothing is written here for a request that is not given up: such a request pays for a
/// look at the set when one of its parts is about to be written, and for nothing when it is
/// over.
#[derive(Default)]
pub struct AbandonedRequests {
    ids: RwLock<HashSet<u64>>,
    /// How many ids are in `ids`, to tell without the lock that there are none. It changes
    /// only with the lock held for writing.
    count: AtomicUsize,
    /// Whether every request of the client is given up, also the ones that come later
    /// ([`AbandonedRequests::abandon_all`]). It is set once, with the lock held for writing,
    /// and read without one.
    all: AtomicBool,
}

impl AbandonedRequests {
    /// An empty set, for a new client.
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// Gives up the request `id`. When this returns, every part of the request is either
    /// already written to its connection or will never be written.
    ///
    /// The id stays in the set until [`AbandonedRequests::forget`] takes it out, which the
    /// owner of the request does once the request is over.
    pub fn abandon(&self, id: u64) {
        let mut ids = self.ids.write().unwrap_or_else(PoisonError::into_inner);
        if ids.insert(id) {
            self.count.fetch_add(1, Ordering::Release);
        }
    }

    /// Gives up every request of the client, the ones on their way and the ones that come
    /// later, for good: for a client that is closed while requests of it may still be on
    /// their way. When this returns, every part of each of them is either already written
    /// to its connection or will never be written.
    ///
    /// The owner of the client calls it before it loses the way to give up one request of
    /// the client ([`AbandonedRequests::abandon`]), if a request can outlive that. No id
    /// goes into the set for it, and forgetting a request does not take it back.
    pub fn abandon_all(&self) {
        // With the lock held for writing, as `abandon`: a part that is being written now
        // is written before this returns.
        let _ids = self.ids.write().unwrap_or_else(PoisonError::into_inner);
        self.all.store(true, Ordering::Release);
    }

    /// Takes the request `id` out of the set, once the request is over. Nothing of it is
    /// written after that: a request that is over is not written whether it is in the set or
    /// not ([`RequestMark::scope`]). The owner of a request can call it for every request
    /// that ends: while no request of the client is given up it takes no lock.
    pub fn forget(&self, id: u64) {
        if self.is_empty() {
            return;
        }
        let mut ids = self.ids.write().unwrap_or_else(PoisonError::into_inner);
        if ids.remove(&id) {
            self.count.fetch_sub(1, Ordering::Release);
        }
    }

    /// Whether no request is in the set. It takes no lock.
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    /// Whether the request `id` was given up and not forgotten yet, or every request of
    /// the client was given up.
    ///
    /// While no request is given up this takes no lock. It is for whoever only saves work
    /// by knowing: what makes sure that nothing of a request is written is
    /// [`RequestMark::write_unless_abandoned`].
    pub fn is_abandoned(&self, id: u64) -> bool {
        self.all.load(Ordering::Acquire)
            || (!self.is_empty()
                && self
                    .ids
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .contains(&id))
    }

    /// Whether the request `id` is given up only because every request of the client is
    /// ([`AbandonedRequests::abandon_all`]): its caller did not give it up, and may still
    /// wait for it.
    pub fn is_abandoned_only_with_all(&self, id: u64) -> bool {
        if !self.all.load(Ordering::Acquire) {
            return false;
        }
        if self.is_empty() {
            return true;
        }
        let ids = self.ids.read().unwrap_or_else(PoisonError::into_inner);
        !ids.contains(&id)
    }

    /// How many requests are in the set. It takes no lock.
    pub fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }
}

/// The mark of one request of a caller: the id of the request, the set where the caller
/// records that it gave the request up, and whether the request is over. Everything that is
/// sent for the request is sent under its mark, however many commands the request takes.
#[derive(Clone)]
pub struct RequestMark {
    requests: Arc<AbandonedRequests>,
    id: u64,
    /// How far the request got: whether a part of it was written, and whether it is over.
    /// The copies of the mark that the parts of the request carry share it, so it lasts as
    /// long as a part that could still be written. A part is written with this lock held,
    /// and the request ends with it held. It is a lock of the request alone: the end of a
    /// request waits for nothing but a part of that request that is being written, and no
    /// other request waits for it.
    so_far: Arc<Mutex<Progress>>,
}

/// How far a request got.
#[derive(Default)]
struct Progress {
    /// Whether a part of the request was written to a connection.
    written: bool,
    /// Whether the request is over.
    over: bool,
}

/// Records that a request is over when the future that runs it ends: when it is done, and
/// when it is dropped before that. Once it has recorded it, every part of the request is
/// either already written to its connection or will never be written, as when the request
/// is given up ([`AbandonedRequests::abandon`]).
struct OverWhenDropped(Arc<Mutex<Progress>>);

impl Drop for OverWhenDropped {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).over = true;
    }
}

tokio::task_local! {
    /// The mark of the request that the current task is making.
    static OF_THIS_TASK: Option<RequestMark>;
}

impl RequestMark {
    /// The mark of the request `id` of the client that owns `requests`, for one request: it
    /// is run once ([`RequestMark::scope`]). An id must not be used again while a request
    /// that had it may still be on its way.
    pub fn new(requests: &Arc<AbandonedRequests>, id: u64) -> Self {
        Self {
            requests: requests.clone(),
            id,
            so_far: Arc::default(),
        }
    }

    /// The id of the request.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Gives the request up. See [`AbandonedRequests::abandon`].
    pub fn abandon(&self) {
        self.requests.abandon(self.id);
    }

    /// Whether the request was given up.
    pub fn is_abandoned(&self) -> bool {
        self.requests.is_abandoned(self.id)
    }

    /// Whether the request is given up only because its client gave up every request, as a
    /// client that is being closed does: its caller did not give it up, and may still wait
    /// for it.
    pub fn is_given_up_only_by_its_client(&self) -> bool {
        self.requests.is_abandoned_only_with_all(self.id)
    }

    /// Runs `request` as the request that this mark belongs to: whatever `request` sends,
    /// through a connection or through a cluster connection, is sent under the mark,
    /// however many commands it takes.
    ///
    /// The request lasts as long as the future that this returns. Once that future is done,
    /// or is dropped, the request is over and no connection writes anything of it any more,
    /// also after its owner forgot it ([`AbandonedRequests::forget`]). The future ends only
    /// after a part that a connection is writing at that moment is written, which does not
    /// wait for anything itself: whoever awaits the request learns its result after that,
    /// so what was written of the request is ahead of whatever they send next on the same
    /// connection, and the rest is never written.
    ///
    /// A request can be over with parts of it not written yet, and nobody having given it
    /// up: a command for several nodes that is done with the first node that answers well,
    /// one that fails with the first node that fails, and one with partial results that
    /// stops waiting for a node at its deadline. Those parts are not written either. A
    /// cluster connection already dropped the ones that it had not handed to the
    /// connection of a node; this adds the ones that such a connection had not written.
    pub fn scope<F: Future>(self, request: F) -> impl Future<Output = F::Output> {
        let over = OverWhenDropped(self.so_far.clone());
        let request = OF_THIS_TASK.scope(Some(self), request);
        async move {
            let _over = over;
            request.await
        }
    }

    /// Runs `work` under no mark, also inside a request: for what a client does for itself
    /// while it serves a request, such as connecting or updating its connections. The
    /// caller of the request does not stop that work by giving the request up.
    pub fn outside_of_a_request<F: Future>(work: F) -> impl Future<Output = F::Output> {
        OF_THIS_TASK.scope(None, work)
    }

    /// Runs `step` under the mark, as [`RequestMark::scope`] does for a future. For a part
    /// of the client that works on the request outside the task of its caller.
    pub fn sync_scope<T>(self, step: impl FnOnce() -> T) -> T {
        OF_THIS_TASK.sync_scope(Some(self), step)
    }

    /// The mark of the request that is being worked on, if this runs inside
    /// [`RequestMark::scope`] or [`RequestMark::sync_scope`] and not inside
    /// [`RequestMark::outside_of_a_request`].
    pub fn of_this_task() -> Option<RequestMark> {
        OF_THIS_TASK.try_with(Clone::clone).ok().flatten()
    }

    /// Whether nobody said if what runs now is part of a request of a caller: it runs
    /// neither inside [`RequestMark::scope`] nor inside
    /// [`RequestMark::outside_of_a_request`]. A binding that lets a caller give a request
    /// up says one or the other for whatever it sends that may have an effect, so a request
    /// in no scope is one that lost its mark on the way.
    pub fn runs_in_no_scope() -> bool {
        OF_THIS_TASK.try_with(|_| ()).is_err()
    }

    /// Writes a part of the request with `write`, unless the request was given up or is
    /// over, and returns what `write` returned. `None` means that nothing was written.
    ///
    /// The look at the set, the look at whether the request is over and the write happen
    /// together: a caller that gives the request up meanwhile gets its answer only after
    /// `write` is done, and so does whoever awaits a request that ends meanwhile. What they
    /// send next comes after this part on the connection.
    ///
    /// A request that was given up is over before its owner forgets it, and the owner takes
    /// it out of the set with the lock that this holds while it looks. So a part that finds
    /// the request out of the set finds it over: forgetting a request never lets a part of
    /// it be written.
    pub fn write_unless_abandoned<T>(&self, write: impl FnOnce() -> T) -> Option<T> {
        let abandoned = self
            .requests
            .ids
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        // With the lock of the set held: a client that gives up every request meanwhile
        // gets its answer only after `write` is done, as one that gives up this request.
        if self.requests.all.load(Ordering::Acquire) || abandoned.contains(&self.id) {
            return None;
        }
        // Held while `write` runs: the end of the request waits for it.
        let mut so_far = self.so_far.lock().unwrap_or_else(PoisonError::into_inner);
        if so_far.over {
            return None;
        }
        // Recorded with the write: whoever answers the request later knows that a part of
        // it may have taken effect.
        so_far.written = true;
        Some(write())
    }

    /// Whether a part of the request was written to a connection. That part may have taken
    /// effect, whatever happened to the request after it.
    pub fn wrote_a_part(&self) -> bool {
        let so_far = self.so_far.lock().unwrap_or_else(PoisonError::into_inner);
        so_far.written
    }

    /// The error that answers a part of a request that was not written because the request
    /// was given up or is over. It is not retried, it does not make the client reconnect, and
    /// it is not a failure of the connection.
    pub fn rejection() -> RedisError {
        RedisError::from((
            ErrorKind::ClientError,
            "The request was not sent",
            ABANDONED_REQUEST_ERROR.to_string(),
        ))
    }

    /// The error that answers a request that was given up or is over, by what was written
    /// of it. If nothing was, it is [`RequestMark::rejection`]: the request was not sent.
    /// If a part was, it says that the request may have taken effect, as the write of a
    /// client that was closed while the write waited for its reply. Neither is retried,
    /// makes the client reconnect, or is a failure of the connection.
    pub fn rejection_by_what_was_written(&self) -> RedisError {
        if !self.wrote_a_part() {
            return Self::rejection();
        }
        RedisError::from((
            ErrorKind::ClientError,
            "The request did not complete",
            ABANDONED_AFTER_WRITING_ERROR.to_string(),
        ))
    }
}

impl fmt::Debug for RequestMark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestMark").field("id", &self.id).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_is_abandoned_until_it_is_forgotten() {
        let requests = AbandonedRequests::new();
        let mark = RequestMark::new(&requests, 7);
        let other = RequestMark::new(&requests, 8);
        assert!(!mark.is_abandoned());

        mark.abandon();
        assert!(mark.is_abandoned());
        assert!(!other.is_abandoned());
        assert_eq!(requests.count(), 1);

        requests.forget(7);
        assert!(!mark.is_abandoned());
        assert_eq!(requests.count(), 0);
    }

    #[test]
    fn a_client_that_gave_up_every_request_writes_no_part_of_any() {
        let requests = AbandonedRequests::new();
        let of_another_client = AbandonedRequests::new();
        let on_its_way = RequestMark::new(&requests, 7);
        let another = RequestMark::new(&of_another_client, 7);
        assert_eq!(on_its_way.write_unless_abandoned(|| 1), Some(1));

        requests.abandon_all();
        // The request that was on its way and one that comes later, with no id in the set.
        let later = RequestMark::new(&requests, 8);
        assert!(on_its_way.is_abandoned());
        assert!(later.is_abandoned());
        assert_eq!(on_its_way.write_unless_abandoned(|| 1), None);
        assert_eq!(later.write_unless_abandoned(|| 1), None);
        assert!(requests.is_empty());

        // The requests of another client are as they were, also the one with the same id.
        assert!(!another.is_abandoned());
        assert_eq!(another.write_unless_abandoned(|| 1), Some(1));

        // Nothing takes it back: not forgetting a request, and not giving one up and
        // forgetting it.
        requests.forget(7);
        requests.abandon(8);
        requests.forget(8);
        requests.abandon_all();
        assert!(on_its_way.is_abandoned());
        assert_eq!(on_its_way.write_unless_abandoned(|| 1), None);
        assert_eq!(later.write_unless_abandoned(|| 1), None);
    }

    #[test]
    fn giving_up_every_request_waits_for_a_part_that_is_being_written() {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;

        let requests = AbandonedRequests::new();
        let part = RequestMark::new(&requests, 1);
        let later = part.clone();
        let (writing, is_writing) = mpsc::channel();
        let (finish, may_finish) = mpsc::channel::<()>();
        let writer = std::thread::spawn(move || {
            part.write_unless_abandoned(|| {
                writing.send(()).unwrap();
                may_finish.recv().unwrap();
            })
        });
        is_writing.recv().unwrap();

        // The client gives up every request while a connection is writing the part.
        let gave_up = Arc::new(AtomicBool::new(false));
        let giving_up = {
            let gave_up = gave_up.clone();
            std::thread::spawn(move || {
                requests.abandon_all();
                gave_up.store(true, Ordering::SeqCst);
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            !gave_up.load(Ordering::SeqCst),
            "every request was given up while a part of one was being written"
        );

        finish.send(()).unwrap();
        assert_eq!(writer.join().unwrap(), Some(()));
        giving_up.join().unwrap();
        assert!(gave_up.load(Ordering::SeqCst));
        // The part was written before the client got its answer. Nothing more is.
        assert_eq!(later.write_unless_abandoned(|| ()), None);
    }

    #[test]
    fn the_set_counts_each_request_once() {
        let requests = AbandonedRequests::new();
        assert!(requests.is_empty());
        // Forgetting a request that was not given up changes nothing.
        requests.forget(1);
        assert!(requests.is_empty());

        requests.abandon(1);
        requests.abandon(1);
        requests.abandon(2);
        assert_eq!(requests.count(), 2);
        requests.forget(3);
        assert_eq!(requests.count(), 2);
        requests.forget(1);
        requests.forget(1);
        assert_eq!(requests.count(), 1);
        requests.forget(2);
        assert!(requests.is_empty());
    }

    #[tokio::test]
    async fn the_work_of_a_client_for_itself_runs_under_no_mark() {
        let requests = AbandonedRequests::new();
        let marks = RequestMark::new(&requests, 5)
            .scope(async {
                let inside = RequestMark::of_this_task().map(|mark| mark.id());
                let own_work = RequestMark::outside_of_a_request(async {
                    RequestMark::of_this_task().map(|mark| mark.id())
                })
                .await;
                let after = RequestMark::of_this_task().map(|mark| mark.id());
                (inside, own_work, after)
            })
            .await;
        assert_eq!(marks, (Some(5), None, Some(5)));
    }

    #[tokio::test]
    async fn only_what_runs_in_no_scope_at_all_is_in_no_scope() {
        assert!(RequestMark::runs_in_no_scope());
        let requests = AbandonedRequests::new();
        let as_a_request = RequestMark::new(&requests, 6)
            .scope(async { RequestMark::runs_in_no_scope() })
            .await;
        let as_own_work =
            RequestMark::outside_of_a_request(async { RequestMark::runs_in_no_scope() }).await;
        assert_eq!((as_a_request, as_own_work), (false, false));
        assert!(RequestMark::runs_in_no_scope());
    }

    #[test]
    fn nothing_is_written_for_an_abandoned_request() {
        let requests = AbandonedRequests::new();
        let mark = RequestMark::new(&requests, 1);
        assert_eq!(mark.write_unless_abandoned(|| "written"), Some("written"));

        mark.abandon();
        assert_eq!(mark.write_unless_abandoned(|| "written"), None);
    }

    #[tokio::test]
    async fn nothing_is_written_for_a_request_that_is_over() {
        let requests = AbandonedRequests::new();
        let mark = RequestMark::new(&requests, 1);
        // A part of the request takes the mark while the request runs, and is written.
        let part = mark
            .scope(async {
                let part = RequestMark::of_this_task().unwrap();
                assert_eq!(part.write_unless_abandoned(|| "written"), Some("written"));
                part
            })
            .await;

        // The request gave its result. Nobody gave it up, and the part is not written.
        assert!(!part.is_abandoned());
        assert_eq!(part.write_unless_abandoned(|| "written"), None);
        // Nor once the owner of the request forgot it.
        requests.forget(1);
        assert_eq!(part.write_unless_abandoned(|| "written"), None);
        // A request that is made later with the same id is another request.
        let later = RequestMark::new(&requests, 1);
        assert_eq!(later.write_unless_abandoned(|| "written"), Some("written"));
    }

    #[tokio::test]
    async fn a_request_that_is_dropped_before_it_is_done_is_over() {
        let requests = AbandonedRequests::new();
        let (part_of_the_request, part) = tokio::sync::oneshot::channel();
        let mut request = Box::pin(RequestMark::new(&requests, 1).scope(async move {
            let _ = part_of_the_request.send(RequestMark::of_this_task().unwrap());
            std::future::pending::<()>().await;
        }));
        assert!(futures::poll!(request.as_mut()).is_pending());
        let part = part.await.unwrap();
        assert_eq!(part.write_unless_abandoned(|| "written"), Some("written"));

        // Whoever ran the request stops waiting for it, as the clock of a client does.
        drop(request);
        assert!(!part.is_abandoned());
        assert_eq!(part.write_unless_abandoned(|| "written"), None);
    }

    #[test]
    fn the_end_of_a_request_waits_for_a_part_that_is_being_written() {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;

        let requests = AbandonedRequests::new();
        let mark = RequestMark::new(&requests, 1);
        let part = mark.clone();
        let (writing, is_writing) = mpsc::channel();
        let (finish, may_finish) = mpsc::channel::<()>();
        let writer = std::thread::spawn(move || {
            part.write_unless_abandoned(|| {
                writing.send(()).unwrap();
                may_finish.recv().unwrap();
            })
        });
        is_writing.recv().unwrap();

        // The request ends while a connection is writing the part.
        let ended = Arc::new(AtomicBool::new(false));
        let ending = {
            let ended = ended.clone();
            std::thread::spawn(move || {
                drop(mark.scope(async {}));
                ended.store(true, Ordering::SeqCst);
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            !ended.load(Ordering::SeqCst),
            "the request ended while its part was being written"
        );

        finish.send(()).unwrap();
        assert_eq!(writer.join().unwrap(), Some(()));
        ending.join().unwrap();
        assert!(ended.load(Ordering::SeqCst));
    }

    #[test]
    fn giving_a_request_up_waits_for_a_part_that_is_being_written() {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;

        let requests = AbandonedRequests::new();
        let mark = RequestMark::new(&requests, 1);
        let part = mark.clone();
        let later = mark.clone();
        let (writing, is_writing) = mpsc::channel();
        let (finish, may_finish) = mpsc::channel::<()>();
        let writer = std::thread::spawn(move || {
            part.write_unless_abandoned(|| {
                writing.send(()).unwrap();
                may_finish.recv().unwrap();
            })
        });
        is_writing.recv().unwrap();

        // The caller gives the request up while a connection is writing the part.
        let gave_up = Arc::new(AtomicBool::new(false));
        let giving_up = {
            let gave_up = gave_up.clone();
            std::thread::spawn(move || {
                mark.abandon();
                gave_up.store(true, Ordering::SeqCst);
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            !gave_up.load(Ordering::SeqCst),
            "the request was given up while its part was being written"
        );

        finish.send(()).unwrap();
        assert_eq!(writer.join().unwrap(), Some(()));
        giving_up.join().unwrap();
        assert!(gave_up.load(Ordering::SeqCst));
        // The part was written before the caller got its answer. Nothing more is.
        assert_eq!(later.write_unless_abandoned(|| ()), None);
    }

    #[test]
    fn the_rejection_is_not_retried_and_is_not_a_connection_failure() {
        let rejection = RequestMark::rejection();
        assert_eq!(rejection.kind(), ErrorKind::ClientError);
        assert!(matches!(
            rejection.retry_method(),
            crate::types::RetryMethod::NoRetry
        ));
        assert!(!rejection.is_connection_dropped());
        assert!(!rejection.is_io_error());
        assert!(!rejection.is_timeout());
        assert!(rejection.to_string().contains(ABANDONED_REQUEST_ERROR));
    }

    /// A client gives up every request, as one that is being closed does. The request that
    /// had written nothing is answered as not sent. The one that had written a part is not:
    /// its caller may still wait for it, and the part may have taken effect.
    #[test]
    fn a_request_is_answered_as_not_sent_only_if_nothing_of_it_was_written() {
        let requests = AbandonedRequests::new();
        let unwritten = RequestMark::new(&requests, 1);
        let written = RequestMark::new(&requests, 2);
        // A part of the second request is written under a copy of its mark, as a
        // connection writes it.
        let of_a_part = written.clone();
        assert_eq!(of_a_part.write_unless_abandoned(|| "part"), Some("part"));
        assert!(written.wrote_a_part());
        assert!(!unwritten.wrote_a_part());

        requests.abandon_all();
        assert_eq!(unwritten.write_unless_abandoned(|| "part"), None);
        assert_eq!(written.write_unless_abandoned(|| "part"), None);
        // A part that was not written leaves the request as it was.
        assert!(!unwritten.wrote_a_part());

        let not_sent = unwritten.rejection_by_what_was_written().to_string();
        assert!(not_sent.contains(ABANDONED_REQUEST_ERROR), "{not_sent}");

        let sent = written.rejection_by_what_was_written();
        assert_eq!(sent.kind(), ErrorKind::ClientError);
        assert!(!sent.is_connection_dropped());
        assert!(!sent.is_io_error());
        assert!(!sent.is_timeout());
        let sent = sent.to_string();
        assert!(sent.contains(ABANDONED_AFTER_WRITING_ERROR), "{sent}");
        assert!(!sent.contains(ABANDONED_REQUEST_ERROR), "{sent}");
        assert!(!sent.contains("was not sent"), "{sent}");
        // The three things that its reader needs.
        assert!(sent.contains("after it was sent"), "{sent}");
        assert!(sent.contains("may have taken effect"), "{sent}");
        assert!(sent.contains("the rest is not sent"), "{sent}");
    }

    /// The caller of a request that only its client gave up may still wait for it. The
    /// caller of a request that it gave up itself does not, whether its client gave up
    /// every request before that, after it, or not at all.
    #[test]
    fn a_request_is_given_up_only_by_its_client_if_its_caller_did_not_give_it_up() {
        let requests = AbandonedRequests::new();
        let by_its_caller = RequestMark::new(&requests, 1);
        let waited_for = RequestMark::new(&requests, 2);
        by_its_caller.abandon();
        assert!(!by_its_caller.is_given_up_only_by_its_client());
        assert!(!waited_for.is_given_up_only_by_its_client());

        requests.abandon_all();
        assert!(by_its_caller.is_abandoned() && waited_for.is_abandoned());
        assert!(!by_its_caller.is_given_up_only_by_its_client());
        assert!(waited_for.is_given_up_only_by_its_client());

        // A caller that gives its request up after that no longer waits for it.
        waited_for.abandon();
        assert!(!waited_for.is_given_up_only_by_its_client());
    }

    /// A part that is not written because its request is over does not count as written,
    /// and the one request that its caller gave up after a part of it was written is the
    /// only one that is answered as sent.
    #[tokio::test]
    async fn only_the_request_that_wrote_a_part_is_answered_as_sent() {
        let requests = AbandonedRequests::new();
        let over = RequestMark::new(&requests, 1);
        over.clone().scope(async {}).await;
        assert_eq!(over.write_unless_abandoned(|| "part"), None);
        assert!(!over.wrote_a_part());

        let given_up = RequestMark::new(&requests, 2);
        assert_eq!(given_up.write_unless_abandoned(|| "part"), Some("part"));
        given_up.abandon();
        let other = RequestMark::new(&requests, 3);
        other.abandon();

        let sent = given_up.rejection_by_what_was_written().to_string();
        assert!(sent.contains(ABANDONED_AFTER_WRITING_ERROR), "{sent}");
        let not_sent = other.rejection_by_what_was_written().to_string();
        assert!(not_sent.contains(ABANDONED_REQUEST_ERROR), "{not_sent}");
        let not_sent = over.rejection_by_what_was_written().to_string();
        assert!(not_sent.contains(ABANDONED_REQUEST_ERROR), "{not_sent}");
    }

    #[tokio::test]
    async fn a_task_has_the_mark_of_its_request_only_inside_its_scope() {
        assert!(RequestMark::of_this_task().is_none());
        let requests = AbandonedRequests::new();
        let inside = RequestMark::new(&requests, 3)
            .scope(async { RequestMark::of_this_task().map(|mark| mark.id()) })
            .await;
        assert_eq!(inside, Some(3));
        assert!(RequestMark::of_this_task().is_none());

        let inside = RequestMark::new(&requests, 4)
            .sync_scope(|| RequestMark::of_this_task().map(|mark| mark.id()));
        assert_eq!(inside, Some(4));
        assert!(RequestMark::of_this_task().is_none());
    }
}
