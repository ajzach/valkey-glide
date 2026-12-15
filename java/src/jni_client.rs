//! JNI client management infrastructure extracted from JNI-java implementation
//! This module provides direct JNI calls to glide-core

use anyhow::Result;
use dashmap::DashMap;
use glide_core::client::Client as GlideClient;
use glide_core::client::ConnectionRequest;
use glide_core::errors::{error_message, error_type};
use jni::JNIEnv;
use jni::JavaVM;
use jni::objects::{GlobalRef, JClass, JObject, JStaticMethodID, JValue};
use jni::signature;
use jni::sys::{JNI_VERSION_1_8, jint, jlong, jstring};
use parking_lot::Mutex;
use redis::{RedisError as ServerError, Value as ServerValue};
use std::ffi::c_void;
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::thread;
use tokio::runtime::Runtime;

#[unsafe(no_mangle)]
pub extern "system" fn JNI_OnLoad(vm: JavaVM, _reserved: *mut c_void) -> jint {
    // Cache JavaVM env for later use
    let _ = JVM.set(Arc::new(vm));

    // Pre-cache MethodCache and JavaValueConversionCache with correct classloader context
    // GlideCoreClientCache and RegistryMethodCache will be cached automatically later
    if let Some(jvm) = JVM.get()
        && let Ok(mut env) = jvm.get_env()
    {
        let _ = get_method_cache(&mut env);
        let _ = crate::get_java_value_conversion_cache(&mut env);
    }

    JNI_VERSION_1_8
}

#[unsafe(no_mangle)]
pub extern "system" fn JNI_OnUnload(_vm: *const JavaVM, _reserved: *const c_void) {
    // Clean up global references by setting cached Options to None
    // This triggers Drop on GlobalRef objects, which calls delete_global_ref
    // Note: All cache functions use unsafe transmute to return static references
    // from OnceLock data that lives for the entire program duration

    if let Some(cache_mutex) = METHOD_CACHE.get() {
        *cache_mutex.lock() = None;
    }

    if let Some(cache_mutex) = GLIDE_CORE_CLIENT_CACHE.get() {
        *cache_mutex.lock() = None;
    }

    // Clean up caches in lib.rs
    crate::cleanup_global_caches();
}

/// Invalidate cached JNI method IDs so the next call re-initializes them.
/// Called when callback completion fails — stale method IDs (e.g. from classloader
/// changes) would cause every subsequent callback to fail permanently. Clearing the
/// cache lets the fallback `find_class` path re-discover the correct method IDs.
///
/// Safe to call at any time: the Mutex<Option<...>> pattern means the next caller
/// will re-populate the cache from the current JNIEnv.
fn invalidate_jni_caches() {
    if let Some(cache_mutex) = METHOD_CACHE.get() {
        *cache_mutex.lock() = None;
    }
    if let Some(cache_mutex) = GLIDE_CORE_CLIENT_CACHE.get() {
        *cache_mutex.lock() = None;
    }
}

// Type aliases for complex types
type PushMessageTuple = (Vec<u8>, Vec<u8>, Option<Vec<u8>>);
type CallbackResult = Result<ServerValue, ServerError>;

// Runtime and JVM statics
pub static JVM: std::sync::OnceLock<Arc<JavaVM>> = std::sync::OnceLock::new();
static RUNTIME: std::sync::OnceLock<Runtime> = std::sync::OnceLock::new();

const DEFAULT_CALLBACK_WORKER_THREADS: usize = 2;

// =========================
// Native buffer registry
// =========================
static NATIVE_BUFFER_REGISTRY: std::sync::OnceLock<dashmap::DashMap<u64, Vec<u8>>> =
    std::sync::OnceLock::new();
static NEXT_NATIVE_BUFFER_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
static TIMED_OUT_CALLBACKS: std::sync::OnceLock<dashmap::DashMap<jlong, ()>> =
    std::sync::OnceLock::new();

fn get_native_buffer_registry() -> &'static dashmap::DashMap<u64, Vec<u8>> {
    NATIVE_BUFFER_REGISTRY.get_or_init(dashmap::DashMap::new)
}

pub fn register_native_buffer(bytes: Vec<u8>) -> (u64, *mut u8, usize) {
    let id = NEXT_NATIVE_BUFFER_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let registry = get_native_buffer_registry();
    registry.insert(id, bytes);
    // Obtain stable pointer/len from stored Vec
    let guard = registry.get(&id).expect("buffer just inserted");
    let ptr = guard.as_ptr() as *mut u8;
    let len = guard.len();
    (id, ptr, len)
}

pub fn free_native_buffer(id: u64) -> bool {
    let registry = get_native_buffer_registry();
    registry.remove(&id).is_some()
}

fn get_timed_out_callbacks() -> &'static dashmap::DashMap<jlong, ()> {
    TIMED_OUT_CALLBACKS.get_or_init(dashmap::DashMap::new)
}

/// The timer of Java is about to complete the future of the request `callback_id` with a
/// timeout: the result of the request is dropped when it comes, without calling Java.
///
/// Java calls it before it completes the future. Nothing but the request itself would ever
/// take the mark out, so every way that the request can end takes it out:
/// - its result comes after the mark: it is dropped, and the mark with it
///   ([`process_callback_job_with_env`]);
/// - its result came before the mark and completed the future: the timer loses the future
///   and takes the mark back ([`take_back_timeout`]);
/// - its result came before the mark, and the timer completed the future before Java was
///   handed that result: Java has no use for it, and says so ([`after_handing_over`]);
/// - an entry failed it on the thread of its caller, so it has no task and no other result:
///   the entry takes the mark out once Java was told ([`ForgetFailedInEntryOnDrop`]).
pub fn mark_callback_timed_out(callback_id: jlong) {
    let registry = get_timed_out_callbacks();
    registry.insert(callback_id, ());
}

fn take_timed_out_callback(callback_id: jlong) -> bool {
    let registry = get_timed_out_callbacks();
    registry.remove(&callback_id).is_some()
}

/// The timer of Java lost the future of the request `callback_id`: the reply, or an error,
/// completed it first. Takes back what the timer gave for the request: the notice that it
/// was given up ([`forget_abandoned_request`]) and the mark of a request that timed out.
pub fn take_back_timeout(callback_id: jlong) {
    forget_abandoned_request(callback_id);
    take_timed_out_callback(callback_id);
}

/// Java was handed the result of the request `callback_id`, and `completed` is whether it
/// completed the future with it. If it did not, the future was complete already. When that
/// was the work of the timer of Java, the timer had marked the request before. This result
/// came before that mark, or it would have been dropped and not handed over, and no other
/// result comes for the request: the mark is taken out here.
fn after_handing_over(callback_id: jlong, completed: bool) {
    if !completed {
        take_timed_out_callback(callback_id);
    }
}

// =========================
// Requests that Java gave up
// =========================

/// The requests that Java stopped waiting for on its own timer, by callback id, with the
/// handle of their client. Java says so before it completes the future of the request
/// ([`abandon_request`]). An entry stays until the result of the request has been handed to
/// Java, or until Java takes it back because the reply had won ([`forget_abandoned_request`]).
///
/// The key is the callback id alone, and whoever forgets a request names it by that id
/// alone. That is right only because a callback id names one request for the life of the
/// process: Java never gives an id again, not after its registry is reset either
/// (`AsyncRegistry.reset()`; its test `reset_doesNotGiveAnIdAgain` fails if it does). Were
/// an id given again while the request that had it before is still in flight, that request
/// would take out the notice of the new one when it ends, here and in the client, and a
/// write that its caller gave up could be sent. The one id that many requests share is 0,
/// which Java gives to a request that it refuses: such a request has no timer, so no
/// notice is ever given for it.
static ABANDONED_REQUESTS: std::sync::OnceLock<DashMap<jlong, u64>> = std::sync::OnceLock::new();

/// At least how many entries [`ABANDONED_REQUESTS`] has, to tell without a lock that it has
/// none, which is the common case. It is raised before an entry goes in and lowered after
/// one comes out, so it is never zero while there is an entry.
static ABANDONED_REQUESTS_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn get_abandoned_requests() -> &'static DashMap<jlong, u64> {
    ABANDONED_REQUESTS.get_or_init(DashMap::new)
}

fn client_of_handle(handle_id: u64) -> Option<GlideClient> {
    get_handle_table()
        .get(&handle_id)
        .map(|entry| entry.value().clone())
}

/// Java stopped waiting for the request `callback_id` of the client `handle_id`. When this
/// returns, what the client had not written of the request will not be sent, if the request
/// runs under a mark, as every request that may have an effect does: it cannot take effect
/// after what its caller does next. A request under no mark, as a plain read of keys, is
/// sent all the same.
///
/// A client is in the handle table from before Java has its handle until Java closes it
/// or its pool lets it go. A client that is out of the table is not told here: it was told
/// when it left that every request of it is given up ([`give_up_every_request_of`]). It
/// keeps nothing of this request that would have to be forgotten, so no entry is kept for
/// it here either. The entry is what lets a request be forgotten, here and in its client,
/// by its callback id alone ([`forget_abandoned_request`]).
pub fn abandon_request(handle_id: u64, callback_id: jlong) {
    abandon_request_in_two_steps(handle_id, callback_id, || {});
}

/// [`abandon_request`], with something to run between its two steps: nothing in the client,
/// and in the tests what another thread can do at that point.
///
/// The client is told first, and the entry goes in after it. Whoever calls this is the
/// timer of Java, which next completes the future of the request, and forgets the request
/// itself if the future was already completed. Another thread forgets the request once it
/// has handed its result to Java, and that can fall anywhere:
/// - Before the client is told: it finds nothing to forget. Java had the result by then, so
///   the timer loses the future and forgets the request, after both steps.
/// - Between the two steps: it finds no entry, and leaves the client as it is. The timer
///   loses the future, as above, and forgets the request here and in the client.
/// - After the two steps: it finds the entry and forgets the request here and in the
///   client. The timer, if it lost the future, finds nothing left.
/// - If the timer wins the future, the other thread came to hand its result later than
///   that, so it forgets after the two steps, as above.
///
/// With the entry first, a thread that forgot between the two steps took the entry out
/// before the client was told, and nothing found the request after that. The client kept
/// it until it was closed, and a client that keeps a request takes a lock at the end of
/// every request that runs under a mark.
///
/// The client can also be out of the handle table, or leave it meanwhile. Whoever takes
/// it out tells it first that every request of it is given up, and takes its entries out
/// once it is out ([`forget_requests_of_client`]). So this looks for the client again once
/// the entry is in:
/// - The client is in the table: its entries are taken out after it leaves, this one with
///   them.
/// - It is not: it left before this looked again, and its entries may have been taken out
///   before this one went in. This takes the entry out itself. Nothing else would if the
///   callback of the request never came, and an entry that stays makes every request that
///   ends look in the map, for the whole process. The client is not made to forget the
///   request: only a request that is over may be forgotten, and this one may not be. The
///   client was told when it left that every request of it is given up.
fn abandon_request_in_two_steps(handle_id: u64, callback_id: jlong, between: impl FnOnce()) {
    use std::sync::atomic::Ordering;
    if let Some(client) = client_of_handle(handle_id) {
        client.abandon_request(callback_id as u64);
    }
    between();
    ABANDONED_REQUESTS_COUNT.fetch_add(1, Ordering::AcqRel);
    if get_abandoned_requests()
        .insert(callback_id, handle_id)
        .is_some()
    {
        ABANDONED_REQUESTS_COUNT.fetch_sub(1, Ordering::AcqRel);
    }
    if client_of_handle(handle_id).is_none()
        && get_abandoned_requests().remove(&callback_id).is_some()
    {
        ABANDONED_REQUESTS_COUNT.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The request `callback_id` is over for Java: its result was handed over, or its reply won
/// against the timer. Takes its entry out, here and in its client. It costs one load while
/// no request is given up.
pub fn forget_abandoned_request(callback_id: jlong) {
    use std::sync::atomic::Ordering;
    if ABANDONED_REQUESTS_COUNT.load(Ordering::Acquire) == 0 {
        return;
    }
    if let Some((_, handle_id)) = get_abandoned_requests().remove(&callback_id) {
        ABANDONED_REQUESTS_COUNT.fetch_sub(1, Ordering::AcqRel);
        if let Some(client) = client_of_handle(handle_id) {
            client.forget_request(callback_id as u64);
        }
    }
}

/// The client `handle_id` is about to leave the handle table: Java closed it, or its pool
/// let it go. Call it before the client is taken out.
///
/// The task of a request that started before keeps its copy of the client and goes on, but
/// Java cannot give that request up any more: its notice looks for the client in the table
/// ([`abandon_request`]). The caller of the request still stops waiting when its timer
/// runs out, and the request could be written after that. So the client is told now that
/// every request of it is given up: what it had not written of the requests that run under
/// a mark is not sent, whether their timers run out later or not. Those are the requests
/// that may have an effect. A request under no mark, as a plain read of keys, is still
/// sent: it has no effect that could come after what its caller does next.
///
/// It is told before it leaves the table, for a timer of Java that runs out meanwhile:
/// - Its notice finds the client in the table: the client is told of that request, as
///   any other time, and it does not matter whether this ran before or runs after.
/// - Its notice does not find the client: the client left the table, so this had returned
///   before. The request was given up with all the others by then, and the timer completes
///   the future only after its notice.
///
/// Told after the client left, a notice between the two would find no client, with the
/// client not told yet.
pub(crate) fn give_up_every_request_of(handle_id: u64) {
    if let Some(client) = client_of_handle(handle_id) {
        client.abandon_every_request();
    }
}

/// The client `handle_id` left the handle table: the entries of its requests go with it.
/// Call it once the client is out of the table: a notice that found the client there just
/// before counts on that order (`abandon_request_in_two_steps`).
///
/// A request whose callback never comes would keep its entry for ever: one whose result
/// could not be handed to Java, or one whose task panicked in a build that unwinds (the
/// library that is published aborts on a panic). And while one entry is left the count is
/// not zero: every request that ends, of any client of the process and a read of keys
/// too, looks in the map where it would read a counter ([`forget_abandoned_request`]).
pub fn forget_requests_of_client(handle_id: u64) {
    use std::sync::atomic::Ordering;
    if ABANDONED_REQUESTS_COUNT.load(Ordering::Acquire) == 0 {
        return;
    }
    let mut gone = 0;
    get_abandoned_requests().retain(|_, handle| {
        let stays = *handle != handle_id;
        if !stays {
            gone += 1;
        }
        stays
    });
    ABANDONED_REQUESTS_COUNT.fetch_sub(gone, Ordering::AcqRel);
}

/// Tells the client that a request is over when the task that made it is done with it,
/// so that the client forgets the request if it was given up.
///
/// Java takes back by itself what it gave up ([`forget_abandoned_request`]). But the
/// client also gives a request up on its own, when the request times out inside it, and
/// Java knows nothing of that one: without this its id would stay in the client for ever.
/// Only a request that runs under a mark can be given up, so only such a request pays for
/// the copy of the client that this keeps. It also runs if the task panics.
pub(crate) struct ForgetRequestOnDrop {
    client: GlideClient,
    callback_id: jlong,
}

impl ForgetRequestOnDrop {
    /// For the request `callback_id` of `client`, if it runs under a mark.
    pub(crate) fn if_marked(
        client: &GlideClient,
        callback_id: jlong,
        marked: bool,
    ) -> Option<Self> {
        marked.then(|| Self {
            client: client.clone(),
            callback_id,
        })
    }
}

impl Drop for ForgetRequestOnDrop {
    fn drop(&mut self) {
        self.client.forget_request(self.callback_id as u64);
    }
}

/// Forgets the request `callback_id`, and takes out its mark of a request that timed out,
/// when an entry that failed it on the thread of its caller is done handing the failure to
/// Java.
///
/// Such a request has no task, and its failure does not go through the callback workers:
/// neither of the two that forget a request sees it, and no result of it comes that would
/// take the mark out. Had the timer of Java run out while the entry was at work, the notice
/// would stay here and in the client until the client is closed, and the mark for as long
/// as the process lives. It takes both back on drop, after Java was told, for the reason
/// the callback workers forget after it: a notice that Java gives later finds its future
/// completed, and Java takes it back, the mark with it.
pub(crate) struct ForgetFailedInEntryOnDrop(pub(crate) jlong);

impl Drop for ForgetFailedInEntryOnDrop {
    fn drop(&mut self) {
        take_back_timeout(self.0);
    }
}

#[cfg(test)]
fn is_given_up(callback_id: jlong) -> bool {
    get_abandoned_requests().contains_key(&callback_id)
}

/// Initialize or return the shared Tokio runtime.
pub(crate) fn get_runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        let worker_threads = glide_core::worker_pool::tokio_worker_threads();

        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .max_blocking_threads(worker_threads * 2)
            .enable_all()
            .thread_name("glide-worker")
            .thread_stack_size(2 * 1024 * 1024)
            .thread_keep_alive(std::time::Duration::from_secs(60))
            .build()
            .expect("Failed to create Tokio runtime")
    })
}

/// Handle table for native clients.
type JniHandleTable = Arc<DashMap<u64, GlideClient>>;
type PendingMap = Arc<DashMap<u64, ConnectionRequest>>;

static JNI_HANDLE_TABLE: std::sync::OnceLock<JniHandleTable> = std::sync::OnceLock::new();
static PENDING_CONFIGS: std::sync::OnceLock<PendingMap> = std::sync::OnceLock::new();

pub(crate) fn get_handle_table() -> &'static JniHandleTable {
    JNI_HANDLE_TABLE.get_or_init(|| Arc::new(DashMap::new()))
}

pub(crate) fn get_pending_map() -> &'static PendingMap {
    PENDING_CONFIGS.get_or_init(|| Arc::new(DashMap::new()))
}

/// Allocate a JNI handle for an ordinary client. Draws from the shared
/// `glide_core::pool::allocate_client_id` sequence (see its doc for why).
pub fn generate_safe_handle() -> u64 {
    glide_core::pool::allocate_client_id()
}

/// Create actual glide-core Valkey client with specified configuration
pub async fn create_glide_client(
    connection_request: ConnectionRequest,
    push_tx: Option<tokio::sync::mpsc::UnboundedSender<redis::PushInfo>>,
) -> Result<GlideClient> {
    let client = GlideClient::new(connection_request, push_tx)
        .await
        .map_err(|e| {
            log::error!("Failed to create glide-core client: {e}");
            anyhow::anyhow!("Failed to create glide-core client: {e}")
        })?;
    Ok(client)
}

pub async fn ensure_client_for_handle(handle_id: u64) -> Result<GlideClient> {
    let table = get_handle_table();
    if let Some(entry) = table.get(&handle_id) {
        return Ok(entry.value().clone());
    }

    // Check for pending config and create lazily
    let pending = {
        let pm = get_pending_map();
        pm.remove(&handle_id).map(|(_, cfg)| cfg)
    };

    if let Some(mut cfg) = pending {
        cfg.lazy_connect = false;

        // Always setup push channel for push message support
        // This enables dynamic subscriptions to work,
        // even when no initial subscriptions are configured
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<redis::PushInfo>();

        let client = create_glide_client(cfg, Some(tx)).await?;
        table.insert(handle_id, client.clone());

        // Register in the glide-core scope registry for scope command execution
        glide_core::scope::register_client(handle_id, client.clone());

        // Always spawn push notification handler
        let jvm_arc = JVM.get().cloned();
        let handle_for_java = handle_id as jlong;
        get_runtime().spawn(async move {
            while let Some(push) = rx.recv().await {
                if let Some(jvm) = jvm_arc.as_ref()
                    && let Ok(mut env) = jvm.attach_current_thread_as_daemon()
                {
                    // Handle push notification callback to Java
                    handle_push_notification(&mut env, handle_for_java, push);
                }
            }
        });

        return Ok(table.get(&handle_id).unwrap().value().clone());
    }

    Err(anyhow::anyhow!("Client not found in handle_table"))
}

pub(crate) fn handle_push_notification(env: &mut JNIEnv, handle_id: jlong, push: redis::PushInfo) {
    use redis::{PushKind, Value};

    let as_bytes = |v: &Value| -> Option<Vec<u8>> {
        match v {
            Value::BulkString(b) => Some(b.to_vec()),
            _ => None,
        }
    };

    let mapped: Option<PushMessageTuple> = match push.kind {
        PushKind::Message | PushKind::SMessage => {
            if push.data.len() >= 2 {
                let channel = as_bytes(&push.data[0]).unwrap_or_default();
                let message = as_bytes(&push.data[1]).unwrap_or_default();
                Some((message, channel, None))
            } else {
                None
            }
        }
        PushKind::PMessage => {
            if push.data.len() >= 3 {
                let pattern = as_bytes(&push.data[0]).unwrap_or_default();
                let channel = as_bytes(&push.data[1]).unwrap_or_default();
                let message = as_bytes(&push.data[2]).unwrap_or_default();
                Some((message, channel, Some(pattern)))
            } else {
                None
            }
        }
        _ => None,
    };

    if let Some((m, c, p)) = mapped {
        let _ = env.push_local_frame(16);
        let jm = env.byte_array_from_slice(&m).ok();
        let jc = env.byte_array_from_slice(&c).ok();
        let jp = p.as_ref().and_then(|pp| env.byte_array_from_slice(pp).ok());

        if let (Some(jm), Some(jc)) = (jm, jc) {
            let jm_obj: JObject = jm.into();
            let jc_obj: JObject = jc.into();
            let jp_obj: JObject = jp.map(Into::into).unwrap_or(JObject::null());

            if let Ok(cache) = get_glide_core_client_cache_safe(env) {
                unsafe {
                    let _ = env.call_static_method_unchecked(
                        &cache.class,
                        cache.on_native_push,
                        signature::ReturnType::Primitive(signature::Primitive::Void),
                        &[
                            JValue::Long(handle_id).as_jni(),
                            JValue::Object(&jm_obj).as_jni(),
                            JValue::Object(&jc_obj).as_jni(),
                            JValue::Object(&jp_obj).as_jni(),
                        ],
                    );
                }
            }
        }

        let _ = unsafe { env.pop_local_frame(&JObject::null()) };
    }
}

/// Cache of required Java method IDs.
#[derive(Clone)]
pub(crate) struct MethodCache {
    async_handle_table_class: GlobalRef,
    complete_callback_method: JStaticMethodID,
    complete_error_with_code_method: JStaticMethodID,
    fail_all_method: JStaticMethodID,
}

static METHOD_CACHE: std::sync::OnceLock<Mutex<Option<MethodCache>>> = std::sync::OnceLock::new();

/// Get or initialize the method cache.
pub(crate) fn get_method_cache(env: &mut JNIEnv) -> Result<MethodCache> {
    let cache_mutex = METHOD_CACHE.get_or_init(|| Mutex::new(None));

    {
        let cache_guard = cache_mutex.lock();
        if let Some(cache) = cache_guard.as_ref() {
            return Ok(cache.clone());
        }
    }

    let class = env
        .find_class("glide/internal/AsyncRegistry")
        .map_err(|e| anyhow::anyhow!("Failed to find AsyncRegistry class: {e}"))?;

    let global_class = env
        .new_global_ref(&class)
        .map_err(|e| anyhow::anyhow!("Failed to create global class reference: {e}"))?;

    let complete_callback_method = env
        .get_static_method_id(&class, "completeCallback", "(JLjava/lang/Object;)Z")
        .map_err(|e| anyhow::anyhow!("Failed to get completeCallback method ID: {e}"))?;

    let complete_error_with_code_method = env
        .get_static_method_id(
            &class,
            "completeCallbackWithErrorCode",
            "(JILjava/lang/String;)Z",
        )
        .map_err(|e| {
            anyhow::anyhow!("Failed to get completeCallbackWithErrorCode method ID: {e}")
        })?;

    let fail_all_method = env
        .get_static_method_id(&class, "failAllWithError", "(Ljava/lang/String;)V")
        .map_err(|e| anyhow::anyhow!("Failed to get failAllWithError method ID: {e}"))?;

    let method_cache = MethodCache {
        async_handle_table_class: global_class,
        complete_callback_method,
        complete_error_with_code_method,
        fail_all_method,
    };

    // Store in cache
    {
        let mut cache_guard = cache_mutex.lock();
        *cache_guard = Some(method_cache.clone());
    }

    Ok(method_cache)
}

/// Callback job type handled by dedicated callback workers
type CallbackJob = (Arc<JavaVM>, jlong, CallbackResult, bool);

/// Global unbounded callback queue sender
static CALLBACK_SENDER: std::sync::OnceLock<Sender<CallbackJob>> = std::sync::OnceLock::new();

fn get_callback_worker_threads() -> usize {
    if let Ok(val) = std::env::var("GLIDE_CALLBACK_WORKER_THREADS") {
        val.parse::<usize>()
            .unwrap_or(DEFAULT_CALLBACK_WORKER_THREADS)
            .max(1)
    } else {
        DEFAULT_CALLBACK_WORKER_THREADS
    }
}

pub fn init_callback_workers() -> &'static Sender<CallbackJob> {
    CALLBACK_SENDER.get_or_init(|| {
        let (tx, rx) = channel::<CallbackJob>();
        let rx = Arc::new(std::sync::Mutex::new(rx));
        let worker_threads = get_callback_worker_threads();

        for i in 0..worker_threads {
            let rx_clone = Arc::clone(&rx);
            thread::Builder::new()
                .name(format!("glide-jni-callback-{i}"))
                .spawn(move || {
                    // Pre-attach to JVM once at thread start. attach_current_thread_as_daemon
                    // keeps the thread attached for its entire lifetime (no detach on drop).
                    // This eliminates per-callback attach overhead and the attach failure window.
                    let Some(jvm) = JVM.get() else {
                        log::error!("Callback worker {i}: JVM not cached, cannot start");
                        return;
                    };
                    let Ok(mut env) = jvm.attach_current_thread_as_daemon() else {
                        log::error!("Callback worker {i}: failed to attach to JVM at startup");
                        return;
                    };

                    loop {
                        let job_opt = {
                            let guard = rx_clone.lock().unwrap();
                            guard.recv().ok()
                        };
                        let Some((_, callback_id, result, binary_mode)) = job_opt else {
                            break;
                        };

                        // Process callback with pre-attached env
                        process_callback_job_with_env(&mut env, callback_id, result, binary_mode);
                        // Only now, with the result handed to Java: a notice that Java gives
                        // later than this finds its future completed, and Java takes it back.
                        forget_abandoned_request(callback_id);
                    }
                })
                .expect("Failed to spawn callback worker thread");
        }

        tx
    })
}

/// Process a callback with an already-attached JNIEnv.
/// Used by pre-attached callback worker threads.
fn process_callback_job_with_env(
    env: &mut JNIEnv,
    callback_id: jlong,
    result: CallbackResult,
    binary_mode: bool,
) {
    if take_timed_out_callback(callback_id) {
        glide_logger::log_debug_rate_limited!(
            "jni_callback",
            5,
            format!(
                "Rust task completed for callback_id={} after Java timeout — result discarded.",
                callback_id
            )
        );
        return;
    }

    match result {
        Ok(server_value) => {
            let _ = env.push_local_frame(16);

            let java_result = if should_use_direct_buffer(&server_value) {
                create_direct_byte_buffer(env, server_value, !binary_mode)
            } else {
                crate::resp_value_to_java(env, server_value, !binary_mode)
            };

            if take_timed_out_callback(callback_id) {
                let _ = unsafe { env.pop_local_frame(&JObject::null()) };
                return;
            }

            match java_result {
                Ok(java_result) => {
                    if let Err(e) = complete_java_callback(env, callback_id, &java_result) {
                        log::error!("JNI completion failed for callback {callback_id}: {e}");
                        let _ = env.exception_clear();
                        invalidate_jni_caches();
                        fail_all_pending_futures(
                            env,
                            "JNI callback completion failed — cached method IDs may be stale",
                        );
                    }
                }
                Err(e) => {
                    let error_code = 0;
                    let error_msg = format!("Response conversion failed: {e}");
                    if let Err(e2) = complete_java_callback_with_error_code(
                        env,
                        callback_id,
                        error_code,
                        &error_msg,
                    ) {
                        log::error!("JNI error completion failed for callback {callback_id}: {e2}");
                        let _ = env.exception_clear();
                        invalidate_jni_caches();
                        fail_all_pending_futures(
                            env,
                            "JNI error callback completion failed — cached method IDs may be stale",
                        );
                    }
                }
            }
            let _ = unsafe { env.pop_local_frame(&JObject::null()) };
        }
        Err(server_err) => {
            if take_timed_out_callback(callback_id) {
                return;
            }

            let error_code = error_type(&server_err) as i32;
            let error_msg = error_message(&server_err);
            if let Err(e) =
                complete_java_callback_with_error_code(env, callback_id, error_code, &error_msg)
            {
                log::error!("JNI error completion failed for callback {callback_id}: {e}");
                let _ = env.exception_clear();
                invalidate_jni_caches();
                fail_all_pending_futures(
                    env,
                    "JNI error callback completion failed — cached method IDs may be stale",
                );
            }
        }
    }
}

/// Wraps `err` as a `ClientError`, so a connection error doesn't close the Java client.
/// A timeout passes through unchanged, since rebuilding it would lose `is_timeout`.
pub(crate) fn client_error_unless_timeout(err: ServerError, context: &'static str) -> ServerError {
    if err.is_timeout() {
        err
    } else {
        ServerError::from((
            redis::ErrorKind::ClientError,
            context,
            glide_core::errors::error_text(&err),
        ))
    }
}

/// Enqueue callback job to dedicated workers.
/// If the channel is dead (all workers terminated), sweeps all pending futures with error.
pub fn complete_callback(
    jvm: Arc<JavaVM>,
    callback_id: jlong,
    result: CallbackResult,
    binary_mode: bool,
) {
    let sender = init_callback_workers();
    if let Err(e) = sender.send((jvm.clone(), callback_id, result, binary_mode)) {
        log::error!("Callback channel dead, sweeping all pending futures: {e}");
        // Workers are dead — sweep the entire AsyncRegistry table
        if let Ok(mut env) = jvm.attach_current_thread_as_daemon() {
            fail_all_pending_futures(
                &mut env,
                "Native callback workers terminated — all pending requests failed",
            );
        } else {
            log::error!(
                "FATAL: Cannot attach to JVM to sweep futures — all pending requests will hang"
            );
        }
    }
}

/// Fail all pending futures in AsyncRegistry by calling failAllWithError from Java.
/// Used when fatal infrastructure failures are detected (channel dead, native panic).
pub fn fail_all_pending_futures(env: &mut JNIEnv, error_msg: &str) {
    let cache = match get_method_cache(env) {
        Ok(c) => c,
        Err(e) => {
            log::error!("Cannot sweep futures — failed to get method cache: {e}");
            return;
        }
    };
    let _ = env.push_local_frame(4);
    let msg = match env.new_string(error_msg) {
        Ok(s) => s,
        Err(e) => {
            log::error!("Cannot sweep futures — failed to create error string: {e}");
            let _ = unsafe { env.pop_local_frame(&JObject::null()) };
            return;
        }
    };
    if let Err(e) = unsafe {
        env.call_static_method_unchecked(
            &cache.async_handle_table_class,
            cache.fail_all_method,
            signature::ReturnType::Primitive(signature::Primitive::Void),
            &[JValue::Object(&msg).as_jni()],
        )
    } {
        log::error!("Failed to sweep pending futures via failAllWithError: {e}");
        let _ = env.exception_clear();
    }
    let _ = unsafe { env.pop_local_frame(&JObject::null()) };
}

/// Complete Java CompletableFuture with success result using cached method IDs.
pub fn complete_java_callback(
    env: &mut JNIEnv,
    callback_id: jlong,
    result: &JObject,
) -> Result<()> {
    let method_cache = get_method_cache(env)?;

    let answer = unsafe {
        env.call_static_method_unchecked(
            &method_cache.async_handle_table_class,
            method_cache.complete_callback_method,
            jni::signature::ReturnType::Primitive(jni::signature::Primitive::Boolean),
            &[
                JValue::Long(callback_id).as_jni(),
                JValue::Object(result).as_jni(),
            ],
        )
    }?;
    after_handing_over(callback_id, answer.z()?);

    Ok(())
}

/// Complete Java CompletableFuture with error code and message using cached method IDs.
pub fn complete_java_callback_with_error_code(
    env: &mut JNIEnv,
    callback_id: jlong,
    error_code: i32,
    error: &str,
) -> Result<()> {
    let method_cache = get_method_cache(env)?;
    let _ = env.push_local_frame(4);
    let error_string = env.new_string(error)?;
    let answer = unsafe {
        env.call_static_method_unchecked(
            &method_cache.async_handle_table_class,
            method_cache.complete_error_with_code_method,
            jni::signature::ReturnType::Primitive(jni::signature::Primitive::Boolean),
            &[
                JValue::Long(callback_id).as_jni(),
                JValue::Int(error_code).as_jni(),
                JValue::Object(&error_string).as_jni(),
            ],
        )
    }?;
    let completed = answer.z()?;
    let _ = unsafe { env.pop_local_frame(&JObject::null()) };
    after_handing_over(callback_id, completed);
    Ok(())
}

/// Check if response should use DirectByteBuffer based on size threshold (16KB)
fn should_use_direct_buffer(value: &ServerValue) -> bool {
    const THRESHOLD: usize = 16 * 1024; // 16KB threshold

    match value {
        redis::Value::BulkString(data) => data.len() > THRESHOLD,
        redis::Value::Array(arr) => {
            // Only offload arrays composed of simple scalar types. Nested arrays/maps lose fidelity
            if arr.iter().any(|elem| !is_simple_scalar(elem)) {
                return false;
            }

            // Calculate total estimated size of array elements
            let total_size: usize = arr.iter().map(estimate_value_size).sum();
            total_size > THRESHOLD
        }
        redis::Value::Map(map) => {
            // Direct buffers are only safe when both keys and values are bulk strings; complex
            // structures (arrays, integers, maps) need full decoding to preserve types.
            if map.iter().any(|(k, v)| {
                !matches!(k, redis::Value::BulkString(_))
                    || !matches!(v, redis::Value::BulkString(_))
            }) {
                return false;
            }

            // Calculate total size of map (keys + values)
            let total_size: usize = map
                .iter()
                .map(|(k, v)| estimate_value_size(k) + estimate_value_size(v))
                .sum();
            total_size > THRESHOLD
        }
        redis::Value::Set(set) => {
            // Sets must also contain only scalar elements to be safely serialized.
            if set.iter().any(|elem| !is_simple_scalar(elem)) {
                return false;
            }

            // Calculate total size of set elements
            let total_size: usize = set.iter().map(estimate_value_size).sum();
            total_size > THRESHOLD
        }
        _ => false, // Other types (Int, Double, Boolean, etc.) are typically small
    }
}

fn is_simple_scalar(value: &ServerValue) -> bool {
    matches!(
        value,
        redis::Value::BulkString(_)
            | redis::Value::SimpleString(_)
            | redis::Value::Int(_)
            | redis::Value::Boolean(_)
            | redis::Value::Double(_)
            | redis::Value::Nil
            | redis::Value::Okay
            | redis::Value::BigNumber(_)
    )
}

/// Estimate the memory size of a ServerValue for threshold calculations
fn estimate_value_size(value: &ServerValue) -> usize {
    match value {
        redis::Value::Nil => 0,
        redis::Value::SimpleString(s) => s.len(),
        redis::Value::BulkString(data) => data.len(),
        redis::Value::Int(_) => 8,    // 64-bit int
        redis::Value::Double(_) => 8, // 64-bit double
        redis::Value::Boolean(_) => 1,
        redis::Value::Array(arr) => {
            arr.iter().map(estimate_value_size).sum::<usize>() + (arr.len() * 8) // overhead
        }
        redis::Value::Map(map) => {
            map.iter()
                .map(|(k, v)| estimate_value_size(k) + estimate_value_size(v))
                .sum::<usize>()
                + (map.len() * 16) // overhead for key-value pairs
        }
        redis::Value::Set(set) => {
            set.iter().map(estimate_value_size).sum::<usize>() + (set.len() * 8) // overhead
        }
        redis::Value::VerbatimString { text, .. } => text.len(),
        redis::Value::BigNumber(num) => num.to_string().len(), // Estimate size as string representation
        redis::Value::Push { data, .. } => data.iter().map(estimate_value_size).sum::<usize>(),
        redis::Value::ServerError(_) => 128, // Estimate for error messages
        redis::Value::Okay => 2,             // "OK"
        redis::Value::Attribute { data, .. } => estimate_value_size(data.as_ref()),
    }
}

/// Create DirectByteBuffer for large responses (>16KB) with zero-copy optimization
fn create_direct_byte_buffer<'local>(
    env: &mut JNIEnv<'local>,
    value: ServerValue,
    encoding_utf8: bool,
) -> Result<JObject<'local>, crate::errors::FFIError> {
    match value {
        redis::Value::BulkString(data) => {
            let (id, ptr, len) = register_native_buffer(data.into());
            let bb = unsafe { env.new_direct_byte_buffer(ptr.cast(), len)? };
            // Register Java-side cleaner to free native buffer when GC'd
            let obj: JObject = bb.into();
            let out = env.new_local_ref(&obj)?;
            register_buffer_cleaner(env, &out, id)?;
            Ok(out)
        }
        redis::Value::Array(arr) => {
            let serialized = serialize_array_to_bytes(arr, encoding_utf8)?;
            let (id, ptr, len) = register_native_buffer(serialized);
            let bb = unsafe { env.new_direct_byte_buffer(ptr.cast(), len)? };
            let obj: JObject = bb.into();
            let out = env.new_local_ref(&obj)?;
            register_buffer_cleaner(env, &out, id)?;
            Ok(out)
        }
        redis::Value::Map(map) => {
            let serialized = serialize_map_vec_to_bytes(map, encoding_utf8)?;
            let (id, ptr, len) = register_native_buffer(serialized);
            let bb = unsafe { env.new_direct_byte_buffer(ptr.cast(), len)? };
            let obj: JObject = bb.into();
            let out = env.new_local_ref(&obj)?;
            register_buffer_cleaner(env, &out, id)?;
            Ok(out)
        }
        _ => {
            // Fall back to regular conversion for other large types
            crate::resp_value_to_java(env, value, encoding_utf8)
        }
    }
}

fn register_buffer_cleaner<'local>(
    env: &mut JNIEnv<'local>,
    buffer: &JObject<'local>,
    id: u64,
) -> Result<(), crate::errors::FFIError> {
    let cache = get_glide_core_client_cache_safe(env).map_err(|_e| {
        // Map to a representative JNI error variant
        jni::errors::Error::JNIEnvMethodNotFound("GlideCoreClient cache")
    })?;
    unsafe {
        env.call_static_method_unchecked(
            &cache.class,
            cache.register_native_buffer_cleaner,
            signature::ReturnType::Primitive(signature::Primitive::Void),
            &[
                JValue::Object(buffer).as_jni(),
                JValue::Long(id as jlong).as_jni(),
            ],
        )?
    };

    Ok(())
}

/// Serialize array to bytes for DirectByteBuffer (simplified binary format)
fn serialize_array_to_bytes(
    arr: Vec<ServerValue>,
    _encoding_utf8: bool,
) -> Result<Vec<u8>, crate::errors::FFIError> {
    const NULL_VALUE: i32 = -1;
    const FALSE_BOOL: u8 = 0;
    const TRUE_BOOL: u8 = 1;

    let mut bytes = Vec::new();

    // Write array marker and length
    bytes.push(b'*'); // RESP array prefix
    bytes.extend_from_slice(&(arr.len() as u32).to_be_bytes());

    for value in arr {
        match value {
            redis::Value::Nil => {
                bytes.push(b'$'); // Bulk string marker
                bytes.extend_from_slice(&NULL_VALUE.to_be_bytes()); // -1 indicates null in binary format
            }
            redis::Value::BulkString(data) => {
                bytes.push(b'$'); // Bulk string marker
                bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
                bytes.extend_from_slice(&data);
            }
            redis::Value::SimpleString(s) => {
                // Normalize "ok" to "OK" while avoiding unnecessary allocations
                if s == "OK" {
                    let data = s.into_bytes();
                    bytes.push(b'+'); // Simple string marker
                    bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(&data);
                } else if s.eq_ignore_ascii_case("ok") {
                    bytes.push(b'+');
                    bytes.extend_from_slice(&2u32.to_be_bytes());
                    bytes.extend_from_slice(b"OK");
                } else {
                    let data = s.into_bytes();
                    bytes.push(b'+');
                    bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(&data);
                }
            }
            redis::Value::Okay => {
                let data = b"OK";
                bytes.push(b'+');
                bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
                bytes.extend_from_slice(data);
            }
            redis::Value::Int(n) => {
                bytes.push(b':'); // Integer marker
                bytes.extend_from_slice(&n.to_be_bytes());
            }
            redis::Value::Double(n) => {
                bytes.push(b','); // Double marker
                bytes.extend_from_slice(&n.to_be_bytes());
            }
            redis::Value::Boolean(b) => {
                bytes.push(b'?'); // Boolean marker
                bytes.push(if b { TRUE_BOOL } else { FALSE_BOOL });
            }
            redis::Value::BigNumber(n) => {
                let data = n.to_string().into_bytes();
                bytes.push(b'('); // BigNumber marker
                bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
                bytes.extend_from_slice(&data);
            }
            _ => {
                // For complex nested types, store as serialized string representation
                let repr = format!("{:?}", value);
                let data = repr.into_bytes();
                bytes.push(b'#'); // Complex type marker
                bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
                bytes.extend_from_slice(&data);
            }
        }
    }

    Ok(bytes)
}

/// Serialize map Vec<(K,V)> to bytes for DirectByteBuffer (simplified binary format)
fn serialize_map_vec_to_bytes(
    map: Vec<(ServerValue, ServerValue)>,
    _encoding_utf8: bool,
) -> Result<Vec<u8>, crate::errors::FFIError> {
    let mut bytes = Vec::new();

    // Write map marker and length
    bytes.push(b'%'); // Map prefix
    bytes.extend_from_slice(&(map.len() as u32).to_be_bytes());

    for (key, value) in map {
        // Serialize key
        if let redis::Value::BulkString(key_data) = key {
            bytes.extend_from_slice(&(key_data.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&key_data);
        } else {
            let key_repr = format!("{:?}", key).into_bytes();
            bytes.extend_from_slice(&(key_repr.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&key_repr);
        }

        // Serialize value
        if let redis::Value::BulkString(value_data) = value {
            bytes.extend_from_slice(&(value_data.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&value_data);
        } else {
            let value_repr = format!("{:?}", value).into_bytes();
            bytes.extend_from_slice(&(value_repr.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&value_repr);
        }
    }

    Ok(bytes)
}

/// Extract optional string parameter from JNI.
pub fn get_optional_string_param_raw(env: &mut JNIEnv, param: jstring) -> Option<String> {
    if param.is_null() {
        return None;
    }
    unsafe {
        let js = jni::objects::JString::from_raw(param);
        env.get_string(&js)
            .ok()
            .map(|s| s.to_str().unwrap_or("").to_string())
    }
}

/// JNI init hook to cache JVM and GlideCoreClient class/methods with correct classloader context.
///
/// This is called from `GlideCoreClient`'s static initializer in Java. We cache the class and
/// method IDs here rather than in `JNI_OnLoad` because `GlideCoreClient` may not be findable
/// via `env.find_class()` during `JNI_OnLoad` in environments with non-standard classloaders
/// (AWS Lambda, Spring Boot with nested JARs). The `class` parameter passed by JNI is already
/// loaded by the application classloader, bypassing `find_class` issues entirely.
///
/// Other caches (`MethodCache`, `JavaValueConversionCache`) are safe to initialize in
/// `JNI_OnLoad` because they only reference standard Java classes (`java/lang/Long`,
/// `java/util/HashMap`, etc.) which are always available from the bootstrap classloader.
#[unsafe(no_mangle)]
pub extern "system" fn Java_glide_internal_GlideCoreClient_onNativeInit(
    mut env: JNIEnv,
    class: JClass,
) {
    // Cache JVM
    if let Ok(jvm) = env.get_java_vm() {
        let _ = JVM.set(Arc::new(jvm));
    }

    // Cache GlideCoreClient class and method IDs with correct classloader context.
    // The 'class' parameter is GlideCoreClient, already loaded by the application classloader.
    if let Ok(global) = env.new_global_ref(&class)
        && let (Ok(on_native_push), Ok(register_cleaner)) = (
            env.get_static_method_id(&class, "onNativePush", "(J[B[B[B)V"),
            env.get_static_method_id(
                &class,
                "registerNativeBufferCleaner",
                "(Ljava/nio/ByteBuffer;J)V",
            ),
        )
    {
        let cache = GlideCoreClientCache {
            class: global,
            on_native_push,
            register_native_buffer_cleaner: register_cleaner,
        };
        let cache_mutex = GLIDE_CORE_CLIENT_CACHE.get_or_init(|| Mutex::new(None));
        *cache_mutex.lock() = Some(cache);
    }
}

/// Native free for DirectByteBuffer-backed native memory (called by Java Cleaner)
#[unsafe(no_mangle)]
pub extern "system" fn Java_glide_internal_GlideCoreClient_freeNativeBuffer(
    _env: JNIEnv,
    _class: JClass,
    id: jlong,
) {
    let id = id as u64;
    let _ = free_native_buffer(id);
}

#[derive(Clone)]
struct GlideCoreClientCache {
    class: GlobalRef,
    on_native_push: JStaticMethodID,
    register_native_buffer_cleaner: JStaticMethodID,
}

static GLIDE_CORE_CLIENT_CACHE: std::sync::OnceLock<Mutex<Option<GlideCoreClientCache>>> =
    std::sync::OnceLock::new();

/// Get GlideCoreClient cache, with fallback dynamic initialization.
///
/// Preferred path: return the cache populated by `onNativeInit` (correct classloader context).
/// Fallback: if `onNativeInit` wasn't called or failed, attempt `find_class` with the provided
/// `env`. This may fail in non-standard classloader environments but keeps the client resilient
/// in standard JVM setups.
fn get_glide_core_client_cache_safe(env: &mut JNIEnv) -> Result<GlideCoreClientCache> {
    let cache_mutex = GLIDE_CORE_CLIENT_CACHE.get_or_init(|| Mutex::new(None));
    {
        let guard = cache_mutex.lock();
        if let Some(ref cache) = *guard {
            return Ok(cache.clone());
        }
    }

    // Fallback: try to initialize dynamically using the provided env
    let class = env.find_class("glide/internal/GlideCoreClient")?;
    let global = env.new_global_ref(&class)?;
    let on_native_push = env.get_static_method_id(&class, "onNativePush", "(J[B[B[B)V")?;
    let register_cleaner = env.get_static_method_id(
        &class,
        "registerNativeBufferCleaner",
        "(Ljava/nio/ByteBuffer;J)V",
    )?;

    let cache = GlideCoreClientCache {
        class: global,
        on_native_push,
        register_native_buffer_cleaner: register_cleaner,
    };

    let mut guard = cache_mutex.lock();
    if guard.is_none() {
        *guard = Some(cache);
    }

    Ok(guard.as_ref().cloned().unwrap())
}

/// Complete a callback with an error synchronously from the JNI calling thread.
/// This bypasses the async callback channel entirely — used for immediate rejection
/// (e.g., inflight limit exceeded) where the Java thread must not park.
///
/// Requires the calling thread to already have a JNIEnv (which JNI entry points always do).
pub fn complete_error_sync(
    env: &mut JNIEnv,
    callback_id: jni::sys::jlong,
    message: &str,
    error_code: i32,
) {
    // Declared first, so dropped last: after Java was told, on every way out of here.
    let _forget_request = ForgetFailedInEntryOnDrop(callback_id);

    let Ok(method_cache) = get_method_cache(env) else {
        log::error!(
            "complete_error_sync: method cache not initialized for callback_id={}",
            callback_id
        );
        return;
    };

    // Create the error message string — a small Java heap allocation,
    // not affected by native memory pressure.
    let Ok(error_msg) = env.new_string(message) else {
        log::error!(
            "complete_error_sync: failed to create error string for callback_id={}",
            callback_id
        );
        return;
    };

    // Call AsyncRegistry.completeCallbackWithErrorCode(callbackId, errorCode, errorMessage)
    let result = unsafe {
        env.call_static_method_unchecked(
            &method_cache.async_handle_table_class,
            method_cache.complete_error_with_code_method,
            jni::signature::ReturnType::Primitive(jni::signature::Primitive::Boolean),
            &[
                jni::sys::jvalue { j: callback_id },
                jni::sys::jvalue { i: error_code },
                jni::sys::jvalue {
                    l: error_msg.as_raw(),
                },
            ],
        )
    };

    if let Err(e) = result {
        log::error!(
            "complete_error_sync: JNI call failed for callback_id={}: {:?}",
            callback_id,
            e
        );
        let _ = env.exception_clear();
    }
}

#[cfg(test)]
mod tests {
    use super::{client_error_unless_timeout, generate_safe_handle, serialize_array_to_bytes};
    use glide_core::errors::{RequestErrorType, error_type};
    use redis::{RedisError, Value, parse_redis_value};

    #[test]
    fn client_error_unless_timeout_passes_timeouts_through() {
        let err: RedisError = std::io::Error::from(std::io::ErrorKind::TimedOut).into();
        let bridged = client_error_unless_timeout(err, "ctx");
        assert_eq!(error_type(&bridged), RequestErrorType::Timeout);
    }

    #[test]
    fn client_error_unless_timeout_keeps_connection_errors_out_of_disconnect() {
        let err: RedisError = std::io::Error::from(std::io::ErrorKind::ConnectionReset).into();
        assert_eq!(error_type(&err), RequestErrorType::Disconnect);
        let bridged = client_error_unless_timeout(err, "ctx");
        assert_eq!(error_type(&bridged), RequestErrorType::Unspecified);
    }

    #[test]
    fn ordinary_handles_and_pooled_ids_never_collide() {
        // Both allocators share one sequence (invariant on `allocate_client_id`).
        use std::collections::HashSet;
        let mut seen = HashSet::new();
        for _ in 0..1000 {
            let handle = generate_safe_handle();
            assert!(
                seen.insert(handle),
                "generate_safe_handle produced a duplicate id: {handle}"
            );
            let pooled = glide_core::pool::allocate_client_id();
            assert!(
                seen.insert(pooled),
                "allocate_client_id collided with an ordinary handle: {pooled}"
            );
        }
    }

    #[test]
    fn serialize_array_to_bytes_encodes_bool_double_bignumber_and_nil() {
        let big_number_value = parse_redis_value(b"(123456789012345678901234567890\r\n").unwrap();
        let Value::BigNumber(big_number) = big_number_value else {
            panic!("expected big number from parser");
        };

        let payload = vec![
            Value::Boolean(true),
            Value::Double(42.25),
            Value::BigNumber(big_number),
            Value::Nil,
        ];

        let bytes = match serialize_array_to_bytes(payload, false) {
            Ok(bytes) => bytes,
            Err(err) => panic!("serialization failed: {err}"),
        };

        // Array header: '*' + 4-byte element count.
        assert_eq!(bytes[0], b'*');
        assert_eq!(u32::from_be_bytes(bytes[1..5].try_into().unwrap()), 4);

        // Element 1: boolean true ('?'+1).
        assert_eq!(bytes[5], b'?');
        assert_eq!(bytes[6], 1);

        // Element 2: double (',' + 8 bytes).
        assert_eq!(bytes[7], b',');
        let decoded_double = f64::from_be_bytes(bytes[8..16].try_into().unwrap());
        assert_eq!(decoded_double, 42.25);

        // Element 3: big number ('(' + len + utf8 digits).
        assert_eq!(bytes[16], b'(');
        let big_number_len = u32::from_be_bytes(bytes[17..21].try_into().unwrap()) as usize;
        let big_number_text = std::str::from_utf8(&bytes[21..21 + big_number_len]).unwrap();
        assert_eq!(big_number_text, "123456789012345678901234567890");

        // Element 4: null bulk string ('$' + -1).
        let null_offset = 21 + big_number_len;
        assert_eq!(bytes[null_offset], b'$');
        assert_eq!(
            i32::from_be_bytes(bytes[null_offset + 1..null_offset + 5].try_into().unwrap()),
            -1
        );
    }
}

#[cfg(test)]
mod timed_out_mark_tests {
    //! Who takes out the mark of a request that timed out in Java, so that none stays for
    //! as long as the process lives. The ids are of this module alone: the marks are shared
    //! by the whole process.

    use super::*;

    fn is_marked(callback_id: jlong) -> bool {
        get_timed_out_callbacks().contains_key(&callback_id)
    }

    #[test]
    fn the_result_that_comes_after_the_mark_takes_it_out() {
        mark_callback_timed_out(920_001);
        assert!(take_timed_out_callback(920_001));
        assert!(!is_marked(920_001));
        assert!(!take_timed_out_callback(920_001));
    }

    #[test]
    fn the_timer_that_lost_the_future_takes_its_mark_back() {
        mark_callback_timed_out(920_002);
        take_back_timeout(920_002);
        assert!(!is_marked(920_002));
    }

    #[test]
    fn a_result_that_java_had_no_use_for_takes_the_mark_out() {
        // The result passed the look at the marks before the timer put this one in, and the
        // timer completed the future before Java was handed the result.
        mark_callback_timed_out(920_003);
        after_handing_over(920_003, false);
        assert!(!is_marked(920_003));
    }

    #[test]
    fn a_result_that_completed_the_future_leaves_the_mark_to_the_timer() {
        // The timer loses the future after this, and takes the mark back itself.
        mark_callback_timed_out(920_004);
        after_handing_over(920_004, true);
        assert!(is_marked(920_004));
        take_back_timeout(920_004);
        assert!(!is_marked(920_004));
    }

    #[test]
    fn an_entry_that_failed_the_request_takes_the_mark_out() {
        // The timer of Java ran out while the entry was at work, and won the future. The
        // request has no task, so no result of it comes that would take the mark out.
        mark_callback_timed_out(920_005);
        drop(ForgetFailedInEntryOnDrop(920_005));
        assert!(!is_marked(920_005));
    }
}

// In a debug build only, which is the one that counts the requests that reach the client in
// no scope.
#[cfg(all(test, debug_assertions))]
mod abandon_notice_tests {
    //! What the native side keeps of a request that Java gave up, with a real client of a
    //! node that only this test listens on.

    use super::*;
    use glide_core::client::{NodeAddress, RequestKind};
    use std::io::{Read, Write};
    use std::sync::atomic::Ordering;

    /// A node that owns every slot. It answers the handshake of a client and `CLUSTER
    /// SLOTS`, and `OK` to the rest, and keeps what it got.
    struct FakeNode {
        port: u16,
        got: Arc<Mutex<Vec<String>>>,
    }

    impl FakeNode {
        fn start() -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let got = Arc::new(Mutex::new(Vec::new()));
            let slots = format!("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:{port}\r\n");
            let received = got.clone();
            thread::spawn(move || {
                for socket in listener.incoming() {
                    let Ok(mut socket) = socket else {
                        return;
                    };
                    let received = received.clone();
                    let slots = slots.clone();
                    thread::spawn(move || {
                        let mut pending = Vec::new();
                        let mut chunk = [0u8; 4096];
                        while let Ok(read @ 1..) = socket.read(&mut chunk) {
                            pending.extend_from_slice(&chunk[..read]);
                            while let Some((words, used)) = first_command(&pending) {
                                pending.drain(..used);
                                received.lock().push(words.join(" "));
                                let reply = match words[0].to_ascii_uppercase().as_str() {
                                    "PING" => "+PONG\r\n".to_string(),
                                    "CLUSTER" => slots.clone(),
                                    _ => "+OK\r\n".to_string(),
                                };
                                if socket.write_all(reply.as_bytes()).is_err() {
                                    return;
                                }
                            }
                        }
                    });
                }
            });
            Self { port, got }
        }

        /// How many times the node got a command that starts with `command`.
        fn got(&self, command: &str) -> usize {
            self.got
                .lock()
                .iter()
                .filter(|got| got.starts_with(command))
                .count()
        }

        /// A cluster client of the node. Its callers await each reply if
        /// `callers_await_each_reply`, as the Java client creates it with
        /// `callerAwaitsEachReply`.
        async fn client(&self, callers_await_each_reply: bool) -> GlideClient {
            let request = ConnectionRequest {
                addresses: vec![NodeAddress {
                    host: "127.0.0.1".to_string(),
                    port: self.port,
                    unix_socket_path: None,
                }],
                cluster_mode_enabled: true,
                protocol: Some(redis::ProtocolVersion::RESP2),
                request_timeout: Some(5_000),
                caller_awaits_each_reply: callers_await_each_reply,
                ..Default::default()
            };
            GlideClient::new(request, None)
                .await
                .unwrap_or_else(|error| panic!("no client of the fake node: {error}"))
        }
    }

    /// The first command in `bytes`, as its words, and how many bytes it takes; `None` if
    /// it is not all there yet.
    fn first_command(bytes: &[u8]) -> Option<(Vec<String>, usize)> {
        fn line(bytes: &[u8], at: usize) -> Option<(&[u8], usize)> {
            let end = at
                + bytes
                    .get(at..)?
                    .windows(2)
                    .position(|pair| pair == b"\r\n")?;
            Some((&bytes[at..end], end + 2))
        }
        fn number(text: &[u8]) -> usize {
            std::str::from_utf8(text).unwrap().parse().unwrap()
        }
        let (header, mut at) = line(bytes, 0)?;
        let mut words = Vec::new();
        for _ in 0..number(&header[1..]) {
            let (length, start) = line(bytes, at)?;
            let end = start + number(&length[1..]);
            if bytes.len() < end + 2 {
                return None;
            }
            words.push(String::from_utf8_lossy(&bytes[start..end]).into_owned());
            at = end + 2;
        }
        Some((words, at))
    }

    fn set() -> redis::Cmd {
        let mut set = redis::cmd("SET");
        set.arg("key").arg("value");
        set
    }

    /// What the task of a request does with a `SET`, as the task of a command does: it asks
    /// for the mark of the request and sends under it.
    async fn send_set(client: &GlideClient, callback_id: jlong) -> redis::RedisResult<ServerValue> {
        let mut cmd = set();
        let mut client = client.clone();
        let request_mark = client.request_mark(callback_id as u64, RequestKind::Command(&cmd));
        GlideClient::as_request(request_mark, client.send_command(&mut cmd, None)).await
    }

    /// What the task of a request does with a `GET`: the client gives it no mark.
    async fn send_get(client: &GlideClient, callback_id: jlong) -> redis::RedisResult<ServerValue> {
        let mut cmd = redis::cmd("GET");
        cmd.arg("key");
        let mut client = client.clone();
        let request_mark = client.request_mark(callback_id as u64, RequestKind::Command(&cmd));
        GlideClient::as_request(request_mark, client.send_command(&mut cmd, None)).await
    }

    fn was_given_up(result: &redis::RedisResult<ServerValue>) -> bool {
        matches!(result, Err(error) if error.to_string().contains(redis::ABANDONED_REQUEST_ERROR))
    }

    // One test for everything that touches the count of the requests given up, which is
    // shared by the whole process: nothing else may change it meanwhile.
    #[tokio::test]
    async fn a_request_that_java_gave_up_is_not_sent_and_is_forgotten_when_java_has_its_result() {
        let node = FakeNode::start();
        let client = node.client(true).await;
        let entries = || ABANDONED_REQUESTS_COUNT.load(Ordering::Acquire);
        assert_eq!(entries(), 0);

        // A client that is in the handle table: it is told at once.
        let handle = generate_safe_handle();
        get_handle_table().insert(handle, client.clone());
        abandon_request(handle, 910_001);
        abandon_request(handle, 910_001); // told twice, kept once
        assert!(is_given_up(910_001));
        assert_eq!(entries(), 1);
        // The mark of the request stops it: nothing is sent.
        assert!(was_given_up(&send_set(&client, 910_001).await));
        assert_eq!(node.got("SET"), 0);

        // Its result is handed to Java: the request is forgotten here and in the client, so
        // a request that is made with that id later is sent.
        forget_abandoned_request(910_001);
        forget_abandoned_request(910_001); // nothing left to forget
        assert!(!is_given_up(910_001));
        assert_eq!(entries(), 0);
        assert!(send_set(&client, 910_001).await.is_ok());
        assert_eq!(node.got("SET"), 1);

        // A read of keys runs under no mark: it is sent even if Java gave it up. The
        // entry here goes when Java has the result, as any other.
        abandon_request(handle, 910_002);
        assert!(send_get(&client, 910_002).await.is_ok());
        assert_eq!(node.got("GET"), 1);
        forget_abandoned_request(910_002);
        assert_eq!(entries(), 0);

        // A client whose callers make no promise stays as it was: its request is sent
        // even if Java gave it up. The entry here still goes when Java has the
        // result.
        let plain_client = node.client(false).await;
        let plain_handle = generate_safe_handle();
        get_handle_table().insert(plain_handle, plain_client.clone());
        abandon_request(plain_handle, 910_004);
        assert_eq!(entries(), 1);
        assert!(send_set(&plain_client, 910_004).await.is_ok());
        assert_eq!(node.got("SET"), 2);
        forget_abandoned_request(910_004);
        assert_eq!(entries(), 0);

        // A client that is out of the handle table: there is nobody to tell and nothing
        // that would have to be forgotten, so the notice takes its entry out again. Nothing
        // else would if the callback of the request never came.
        let closed_handle = generate_safe_handle();
        abandon_request(closed_handle, 910_005);
        assert!(!is_given_up(910_005));
        assert_eq!(entries(), 0);

        // The entries of a client go when it leaves the table, also if the callbacks of
        // their requests never come. The entries of other clients stay.
        get_handle_table().insert(closed_handle, plain_client.clone());
        abandon_request(closed_handle, 910_006);
        abandon_request(plain_handle, 910_007);
        assert_eq!(entries(), 2);
        get_handle_table().remove(&closed_handle);
        forget_requests_of_client(closed_handle);
        assert!(!is_given_up(910_006));
        assert!(is_given_up(910_007));
        forget_abandoned_request(910_007);
        assert_eq!(entries(), 0);

        // The client gives a request up by itself when the request times out inside it.
        // Java knows nothing of that one, so there is no entry here: the task of the
        // request forgets it when it is done, and a request made with that id later is
        // sent. A request with no mark keeps nothing for that.
        client.abandon_request(910_008);
        assert_eq!(entries(), 0);
        assert!(was_given_up(&send_set(&client, 910_008).await));
        assert!(ForgetRequestOnDrop::if_marked(&client, 910_008, false).is_none());
        drop(ForgetRequestOnDrop::if_marked(&client, 910_008, true));
        assert!(send_set(&client, 910_008).await.is_ok());
        assert_eq!(node.got("SET"), 3);

        // A request that nobody gave up is sent, and the count of requests that reached the
        // client in no scope is still zero.
        assert!(send_set(&client, 910_003).await.is_ok());
        assert_eq!(node.got("SET"), 4);
        assert_eq!(client.requests_in_no_scope().await, 0);

        // An entry that fails a request on the thread of its caller forgets it once Java
        // was told: such a request has no task and no callback that would. That the
        // entries do so is seen from Java, in `AbandonNoticeNativeTest`.
        abandon_request(handle, 910_009);
        assert_eq!(entries(), 1);
        drop(ForgetFailedInEntryOnDrop(910_009));
        assert!(!is_given_up(910_009));
        assert_eq!(entries(), 0);
        assert!(send_set(&client, 910_009).await.is_ok());
        assert_eq!(node.got("SET"), 5);

        // Another thread can forget a request between the two steps of its notice: a
        // callback worker, or an entry that failed, once Java has the result. The timer of
        // Java then finds the future completed and forgets the request itself. Nothing of
        // the request is left, here or in the client: a request with that id is sent.
        abandon_request_in_two_steps(handle, 910_010, || forget_abandoned_request(910_010));
        forget_abandoned_request(910_010); // the timer, which lost the future
        assert!(!is_given_up(910_010));
        assert_eq!(entries(), 0);
        assert!(send_set(&client, 910_010).await.is_ok());
        assert_eq!(node.got("SET"), 6);

        // A client that leaves the handle table is told that every request of it is given
        // up. The task of a request that is on its way keeps its copy of the client, and
        // the notice of Java for it finds nobody in the table: its write is not sent all
        // the same, and neither is one that comes later. The client that stays is as it
        // was. That the client is told when Java closes it is seen from Java.
        let leaving = node.client(true).await;
        let leaving_handle = generate_safe_handle();
        get_handle_table().insert(leaving_handle, leaving.clone());
        give_up_every_request_of(leaving_handle);
        get_handle_table().remove(&leaving_handle);
        abandon_request(leaving_handle, 910_011); // the timer of Java: nobody to tell
        assert!(!is_given_up(910_011));
        assert_eq!(entries(), 0);
        assert!(was_given_up(&send_set(&leaving, 910_011).await));
        assert!(was_given_up(&send_set(&leaving, 910_012).await));
        assert_eq!(node.got("SET"), 6);
        assert!(send_set(&client, 910_013).await.is_ok());
        assert_eq!(node.got("SET"), 7);

        // A pool lets go of the handle of a client the same way, when it discards the
        // client and when the pool is destroyed: the client is told, then it is out of the
        // table, and then its entries go.
        let pooled = node.client(true).await;
        let pooled_handle = generate_safe_handle();
        get_handle_table().insert(pooled_handle, pooled.clone());
        abandon_request(pooled_handle, 910_016);
        assert_eq!(entries(), 1);
        crate::jni_pool::let_go_of_client_handle(pooled_handle);
        assert!(!get_handle_table().contains_key(&pooled_handle));
        assert_eq!(entries(), 0);
        assert!(was_given_up(&send_set(&pooled, 910_014).await));
        assert_eq!(node.got("SET"), 7);

        // A client can leave the table between the two steps of a notice for it: the
        // notice found it and told it, and its entry goes in when the entries of the
        // client were already taken out. The notice takes it out the same way.
        let crossed = node.client(true).await;
        let crossed_handle = generate_safe_handle();
        get_handle_table().insert(crossed_handle, crossed.clone());
        abandon_request_in_two_steps(crossed_handle, 910_015, || {
            crate::jni_pool::let_go_of_client_handle(crossed_handle)
        });
        assert!(!is_given_up(910_015));
        assert_eq!(entries(), 0);
        assert!(was_given_up(&send_set(&crossed, 910_015).await));
        assert_eq!(node.got("SET"), 7);

        get_handle_table().remove(&handle);
        get_handle_table().remove(&plain_handle);
    }
}
