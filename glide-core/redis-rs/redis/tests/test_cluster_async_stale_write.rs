#![cfg(all(feature = "cluster-async", feature = "tokio-comp"))]
//! A write that the client sent on a connection it later replaced must not be applied by the
//! node after a newer write of the same key that the client sent on the new connection and
//! that was acknowledged.
//!
//! The cluster client replaces the connection to a node that stopped reading: once the
//! connection's pipeline channel is full and makes no progress, a request fails with "Pipeline
//! channel full — connection likely dead", and the client opens a new connection to the node.
//! The writes that were already handed to the old connection stay in its queue and in the
//! socket buffers, and the node gets them when it reads that connection again. Nothing orders
//! them with respect to the writes on the new connection.
//!
//! The test runs the client against a node made for it (`FakeNode`, over real TCP in this
//! process, so the client's own connections, queues and reconnect logic run). The node picks
//! an order between its connections that a server is free to pick: it serves the new
//! connection first, and goes back to the connection it had stopped reading only after it has
//! applied and answered a write of the key on the new one, or `STALLED_CONNECTION_HOLD` after
//! it stopped reading, whichever comes first. The time limit lets a client pass that does not
//! use the new connection until the old one has finished: the client sends the new write
//! after `old` has been applied. It also lets a client pass whose new write just took longer
//! than that to reach the node; both say "the node went back to the old connection by the time
//! limit", and the test cannot tell them apart. A client that sends the new write on the new
//! connection at once fails with "stale value".
//!
//! On every outcome the test prints what the node saw (`FakeNode::report`) and how long the
//! new write took to get its answer. Run it with `--nocapture` to see them when it passes.
//!
//! Every panic that starts with "scenario not reached" means the test could not set the
//! situation up; it says nothing about the order of the writes. The failure that shows the
//! defect starts with "stale value".

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use redis::cluster::ClusterClient;
use redis::cluster_async::testing::MANAGEMENT_CONN_NAME;
use redis::cluster_async::ClusterConnection;
use redis::{cmd, ProtocolVersion, RedisResult, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, timeout_at, Instant};

/// The key whose writes the test orders.
const KEY: &str = "stale-write-key";
/// The key of the writes that only fill the old connection.
const FILLER_KEY: &str = "stale-write-filler";

/// Longer than the two 100 ms ticks without progress after which a full pipeline channel
/// is taken for a dead connection.
///
/// Shorter than `STALLED_CONNECTION_HOLD`, and it has to stay so: if the new write went out
/// on the old connection, it times out before the node reads that connection again, and the
/// test says "scenario not reached" instead of passing.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the client waits for a connection it replaces to finish its requests before it
/// uses the new one anyway. Longer than `STALLED_CONNECTION_HOLD` with room for the node to
/// answer what it reads from the old connection, so that a client that waits for it does not
/// give up before the node went back to it.
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);

const FILLER_VALUE_LEN: usize = 16 * 1024;
const FILLER_BATCH: usize = 16;
const FILLER_PAUSE: Duration = Duration::from_millis(10);
/// 96 MiB of writes: several times what the socket buffers of both ends, the connection's
/// write queue (512 KiB) and its pipeline channel (50 requests) hold together.
const MAX_FILLER_WRITES: usize = 6_000;

/// How long the node keeps away from the connection it stopped reading, counted from the
/// moment it stopped, if no write of the key reaches it on a newer connection before.
///
/// Longer than what steps 2 to 4 of the scenario take: the client takes the old connection for
/// dead at the latest when `old` times out (`RESPONSE_TIMEOUT` after the stall), and step 4
/// waits for the last filler write, sent then, to time out too: about twice
/// `RESPONSE_TIMEOUT`. A client that sends the new write on the new connection at once reaches
/// the node before this.
const STALLED_CONNECTION_HOLD: Duration = Duration::from_secs(10);

const CONNECT_LIMIT: Duration = Duration::from_secs(10);
const OLD_WRITE_ARRIVAL_LIMIT: Duration = Duration::from_secs(5);
const FILL_LIMIT: Duration = Duration::from_secs(20);
const PENDING_WRITES_LIMIT: Duration = Duration::from_secs(15);
const NEW_CONNECTION_LIMIT: Duration = Duration::from_secs(10);
const NEW_WRITE_LIMIT: Duration = Duration::from_secs(15);
const SETTLE_LIMIT: Duration = Duration::from_secs(15);
const SETTLE_QUIET: Duration = Duration::from_secs(1);
const READ_LIMIT: Duration = Duration::from_secs(5);
/// More than the sum of the waits of the scenario (115 s).
const TEST_LIMIT: Duration = Duration::from_secs(140);

/// A write of `KEY`, as the node applied it.
#[derive(Clone, Debug)]
#[allow(dead_code)] // Read through `Debug`, in the report of a failure.
struct KeyWrite {
    /// The number of the connection it came on, in the order the node accepted them.
    connection: usize,
    /// Whether that connection was opened after the node stopped reading.
    opened_after_stall: bool,
    value: String,
}

#[derive(Default)]
struct NodeState {
    /// The node stopped reading the data connections it had.
    stalled: bool,
    /// The node reads those connections again.
    released: bool,
    released_by_time_limit: bool,
    connections_after_stall: usize,
    /// `PING`s answered on connections opened after the stall: the client's check of a
    /// new connection.
    pings_after_stall: usize,
    /// Bytes arrived on a connection that the node is not reading.
    bytes_wait_on_stalled_connection: bool,
    /// Bytes read from the data connections opened before the stall.
    bytes_from_earlier_connections: usize,
    values: HashMap<Vec<u8>, Vec<u8>>,
    /// The writes of `KEY`, in the order the node applied them.
    key_writes: Vec<KeyWrite>,
    unknown_commands: Vec<String>,
    problems: Vec<String>,
}

impl NodeState {
    /// Whether the node reads and applies the requests of a data connection.
    fn serves(&self, opened_after_stall: bool) -> bool {
        opened_after_stall || !self.stalled || self.released
    }
}

/// A cluster of one node that owns every slot, listening on a local TCP port.
///
/// It answers what the client sends to set a connection up, `CLUSTER SLOTS`, `SET` and
/// `GET`. `stall` makes it stop reading the data connections it has, as a node that stopped
/// would; connections opened later are served. It always serves the client's management
/// connection: only the order between the data connections is under test.
struct FakeNode {
    port: u16,
    state: Mutex<NodeState>,
    /// Signalled on every change of `state`.
    changed: watch::Sender<()>,
}

impl FakeNode {
    async fn start() -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the node could not listen");
        let port = listener
            .local_addr()
            .expect("the node has no local address")
            .port();
        let (changed, _) = watch::channel(());
        let node = Arc::new(FakeNode {
            port,
            state: Mutex::default(),
            changed,
        });
        tokio::spawn(accept_connections(node.clone(), listener));
        node
    }

    fn read<R>(&self, read: impl FnOnce(&NodeState) -> R) -> R {
        let state = self.state.lock().unwrap();
        read(&state)
    }

    fn update<R>(&self, update: impl FnOnce(&mut NodeState) -> R) -> R {
        let result = {
            let mut state = self.state.lock().unwrap();
            update(&mut state)
        };
        self.changed.send_replace(());
        result
    }

    /// Waits until `condition` holds. Returns whether it held before `limit` passed; with no
    /// limit it returns only when it holds.
    async fn wait_until(
        &self,
        limit: Option<Duration>,
        condition: impl Fn(&NodeState) -> bool,
    ) -> bool {
        let mut changes = self.changed.subscribe();
        let deadline = limit.map(|limit| Instant::now() + limit);
        loop {
            // Mark the state as seen before looking at it, so that a change made after this
            // line ends the wait below.
            drop(changes.borrow_and_update());
            if self.read(&condition) {
                return true;
            }
            match deadline {
                Some(deadline) => {
                    if timeout_at(deadline, changes.changed()).await.is_err() {
                        return self.read(&condition);
                    }
                }
                None => {
                    let _ = changes.changed().await;
                }
            }
        }
    }

    /// From now on the node does not read the data connections it has.
    fn stall(&self) {
        self.update(|state| state.stalled = true);
    }

    fn release_stalled_connections(&self, by_time_limit: bool) {
        self.update(|state| {
            if !state.released {
                state.released = true;
                state.released_by_time_limit = by_time_limit;
            }
        });
    }

    fn release_stalled_connections_after(self: &Arc<Self>, limit: Duration) {
        let node = self.clone();
        tokio::spawn(async move {
            sleep(limit).await;
            node.release_stalled_connections(true);
        });
    }

    /// Applies `command` and returns its reply, and whether the node now goes back to the
    /// connections it stopped reading. `None` if the node is not serving the connection:
    /// the command was not applied.
    fn apply(
        &self,
        connection: usize,
        opened_after_stall: bool,
        is_management: bool,
        command: &[Vec<u8>],
    ) -> Option<(Vec<u8>, bool)> {
        let word = |index: usize| {
            command
                .get(index)
                .map(|word| String::from_utf8_lossy(word).to_uppercase())
                .unwrap_or_default()
        };
        let (name, subcommand) = (word(0), word(1));
        let cluster_slots = self.cluster_slots();
        self.update(|state| {
            if !is_management && !state.serves(opened_after_stall) {
                return None;
            }
            let mut releases = false;
            let reply = match (name.as_str(), subcommand.as_str()) {
                ("PING", _) => {
                    if opened_after_stall {
                        state.pings_after_stall += 1;
                    }
                    b"+PONG\r\n".to_vec()
                }
                ("CLIENT", _) | ("READONLY", _) | ("SELECT", _) => b"+OK\r\n".to_vec(),
                ("CLUSTER", "SLOTS") => cluster_slots,
                ("SET", _) if command.len() == 3 => {
                    if command[1] == KEY.as_bytes() {
                        state.key_writes.push(KeyWrite {
                            connection,
                            opened_after_stall,
                            value: String::from_utf8_lossy(&command[2]).into_owned(),
                        });
                        releases = opened_after_stall;
                    }
                    state.values.insert(command[1].clone(), command[2].clone());
                    b"+OK\r\n".to_vec()
                }
                ("GET", _) if command.len() == 2 => match state.values.get(&command[1]) {
                    Some(value) => {
                        let mut reply = format!("${}\r\n", value.len()).into_bytes();
                        reply.extend_from_slice(value);
                        reply.extend_from_slice(b"\r\n");
                        reply
                    }
                    None => b"$-1\r\n".to_vec(),
                },
                _ => {
                    state.unknown_commands.push(format!("{name} {subcommand}"));
                    format!("-ERR unknown command '{name}'\r\n").into_bytes()
                }
            };
            Some((reply, releases))
        })
    }

    /// The reply to `CLUSTER SLOTS`: this node owns every slot.
    fn cluster_slots(&self) -> Vec<u8> {
        format!(
            "*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$9\r\n127.0.0.1\r\n:{}\r\n$40\r\n{}\r\n",
            self.port,
            "0".repeat(40)
        )
        .into_bytes()
    }

    fn value_of_key(&self) -> Option<String> {
        self.read(|state| {
            state
                .values
                .get(KEY.as_bytes())
                .map(|value| String::from_utf8_lossy(value).into_owned())
        })
    }

    /// What the node saw. Printed on every outcome of the test.
    fn report(&self) -> String {
        self.read(|state| {
            format!(
                "writes of the key, in the order the node applied them: {:?}\n\
                 connections opened after the node stopped reading: {}; \
                 the node went back to the connection it had stopped reading because of its \
                 time limit: {}; requests the node does not know: {:?}; problems: {:?}",
                state.key_writes,
                state.connections_after_stall,
                state.released_by_time_limit,
                state.unknown_commands,
                state.problems
            )
        })
    }
}

async fn accept_connections(node: Arc<FakeNode>, listener: TcpListener) {
    let mut connection = 0;
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        connection += 1;
        let opened_after_stall = node.update(|state| {
            if state.stalled {
                state.connections_after_stall += 1;
            }
            state.stalled
        });
        tokio::spawn(serve_connection(
            node.clone(),
            stream,
            connection,
            opened_after_stall,
        ));
    }
}

async fn serve_connection(
    node: Arc<FakeNode>,
    mut stream: TcpStream,
    connection: usize,
    opened_after_stall: bool,
) {
    let mut received: Vec<u8> = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    let mut is_management = false;
    let mut looked_for_waiting_bytes = false;
    loop {
        if !is_management && !node.read(|state| state.serves(opened_after_stall)) {
            // Not served: read nothing, so that what the client writes piles up as it does
            // for a node that stopped reading. Only notice, without taking them, that bytes
            // arrived.
            if looked_for_waiting_bytes {
                node.wait_until(None, |state| state.serves(opened_after_stall))
                    .await;
            } else {
                let mut byte = [0u8; 1];
                tokio::select! {
                    biased;
                    _ = node.wait_until(None, |state| state.serves(opened_after_stall)) => {}
                    peeked = stream.peek(&mut byte) => {
                        looked_for_waiting_bytes = true;
                        if matches!(peeked, Ok(count) if count > 0) {
                            node.update(|state| state.bytes_wait_on_stalled_connection = true);
                        }
                    }
                }
            }
            continue;
        }

        // Apply the next request, if all of it arrived.
        match parse_command(&received) {
            Err(problem) => {
                node.update(|state| {
                    state
                        .problems
                        .push(format!("connection {connection}: {problem}"))
                });
                return;
            }
            Ok(Some((command, length))) => {
                let named_as_management = command.len() == 3
                    && command[0].eq_ignore_ascii_case(b"CLIENT")
                    && command[1].eq_ignore_ascii_case(b"SETNAME")
                    && command[2] == MANAGEMENT_CONN_NAME.as_bytes();
                is_management = is_management || named_as_management;
                let Some((reply, releases)) =
                    node.apply(connection, opened_after_stall, is_management, &command)
                else {
                    // The node stopped serving this connection in between: the request
                    // stays unapplied, as if it had not been read.
                    continue;
                };
                received.drain(..length);
                if stream.write_all(&reply).await.is_err() {
                    return;
                }
                if releases {
                    // The newer write is applied and answered: only now the node goes back
                    // to the connection it had stopped reading.
                    node.release_stalled_connections(false);
                }
                continue;
            }
            Ok(None) => {}
        }

        let read = tokio::select! {
            biased;
            _ = node.wait_until(None, |state| !state.serves(opened_after_stall)),
                if !is_management => continue,
            read = stream.read(&mut chunk) => read,
        };
        match read {
            Ok(0) | Err(_) => return,
            Ok(count) => {
                received.extend_from_slice(&chunk[..count]);
                if !opened_after_stall && !is_management {
                    node.update(|state| state.bytes_from_earlier_connections += count);
                }
            }
        }
    }
}

/// A whole command: its words, and how many bytes of the input it took.
type ParsedCommand = (Vec<Vec<u8>>, usize);

/// Parses the request at the start of `input`: an array of bulk strings. Returns its words
/// and its length in bytes, or `None` if not all of it arrived yet.
fn parse_command(input: &[u8]) -> Result<Option<ParsedCommand>, String> {
    let mut at = 0;
    let Some(count) = parse_length(input, &mut at, b'*')? else {
        return Ok(None);
    };
    let mut command = Vec::with_capacity(count);
    for _ in 0..count {
        let Some(length) = parse_length(input, &mut at, b'$')? else {
            return Ok(None);
        };
        let end = at + length;
        if input.len() < end + 2 {
            return Ok(None);
        }
        command.push(input[at..end].to_vec());
        at = end + 2;
    }
    Ok(Some((command, at)))
}

/// Reads the line `<marker><number>\r\n` at `*at` and moves `*at` past it. `None` if the
/// line did not arrive whole yet.
fn parse_length(input: &[u8], at: &mut usize, marker: u8) -> Result<Option<usize>, String> {
    let rest = &input[*at..];
    let Some(end) = rest.windows(2).position(|pair| pair == b"\r\n") else {
        return Ok(None);
    };
    let line = &rest[..end];
    let number = line
        .strip_prefix(&[marker])
        .and_then(|digits| std::str::from_utf8(digits).ok())
        .and_then(|digits| digits.parse::<usize>().ok());
    match number {
        Some(number) => {
            *at += end + 2;
            Ok(Some(number))
        }
        None => Err(format!(
            "unexpected line in a request: {:?}",
            String::from_utf8_lossy(line)
        )),
    }
}

async fn set(connection: &mut ClusterConnection, key: &str, value: &str) -> RedisResult<Value> {
    let mut command = cmd("SET");
    command.arg(key).arg(value);
    command.query_async(connection).await
}

async fn get(connection: &mut ClusterConnection, key: &str) -> RedisResult<Option<String>> {
    let mut command = cmd("GET");
    command.arg(key);
    command.query_async(connection).await
}

fn spawn_set(
    connection: &ClusterConnection,
    key: &'static str,
    value: String,
) -> JoinHandle<RedisResult<Value>> {
    let mut connection = connection.clone();
    tokio::spawn(async move { set(&mut connection, key, &value).await })
}

fn scenario_not_reached(node: &FakeNode, what: &str) -> ! {
    panic!("scenario not reached: {what}\n{}", node.report())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_of_a_replaced_connection_is_not_applied_after_a_newer_acknowledged_write() {
    let node = FakeNode::start().await;
    if timeout(TEST_LIMIT, stale_write_scenario(node.clone()))
        .await
        .is_err()
    {
        scenario_not_reached(&node, &format!("the test did not end in {TEST_LIMIT:?}"));
    }
}

async fn stale_write_scenario(node: Arc<FakeNode>) {
    let client = ClusterClient::builder(vec![format!("redis://127.0.0.1:{}", node.port)])
        // The node speaks RESP2 only. The default of the builder is RESP3, which opens every
        // connection with `HELLO 3`.
        .use_protocol(ProtocolVersion::RESP2)
        // The client sends nothing a second time on its own: every write below is sent once.
        .retries(0)
        .response_timeout(RESPONSE_TIMEOUT)
        .connection_timeout(CONNECTION_TIMEOUT)
        .build()
        .expect("the client could not be built");
    let mut connection = match timeout(
        CONNECT_LIMIT,
        client.get_async_connection(None, None, None, None),
    )
    .await
    {
        Ok(Ok(connection)) => connection,
        other => scenario_not_reached(
            &node,
            &format!(
                "the client did not connect: {:?}",
                other.map(|result| result.err())
            ),
        ),
    };

    // 1. The node works: a first write is applied and acknowledged.
    let first = set(&mut connection, KEY, "v0").await;
    if !matches!(first, Ok(Value::Okay)) {
        scenario_not_reached(&node, &format!("the first write failed: {first:?}"));
    }

    // 2. The node stops reading the data connection. The client sends `old` on it: the node
    //    has the bytes, unread.
    node.stall();
    node.release_stalled_connections_after(STALLED_CONNECTION_HOLD);
    let old_write = spawn_set(&connection, KEY, "old".to_string());
    if !node
        .wait_until(Some(OLD_WRITE_ARRIVAL_LIMIT), |state| {
            state.bytes_wait_on_stalled_connection
        })
        .await
    {
        scenario_not_reached(&node, "the old write did not arrive at the node");
    }

    // 3. More writes, of another key, until that connection is full and the client takes it
    //    for dead and opens a new one.
    let filler_value = "x".repeat(FILLER_VALUE_LEN);
    let mut fillers = Vec::new();
    let filling_started = Instant::now();
    while !node.read(|state| state.connections_after_stall > 0) {
        if fillers.len() >= MAX_FILLER_WRITES || filling_started.elapsed() >= FILL_LIMIT {
            scenario_not_reached(
                &node,
                &format!(
                    "the client opened no new connection after {} writes of {} bytes in {:?}",
                    fillers.len(),
                    FILLER_VALUE_LEN,
                    filling_started.elapsed()
                ),
            );
        }
        for _ in 0..FILLER_BATCH {
            fillers.push(spawn_set(&connection, FILLER_KEY, filler_value.clone()));
        }
        sleep(FILLER_PAUSE).await;
    }

    // 4. Every caller of those writes has its answer. The caller of `old` got an error: the
    //    node has not read it.
    let pending_deadline = Instant::now() + PENDING_WRITES_LIMIT;
    let old_reply = match timeout_at(pending_deadline, old_write).await {
        Ok(Ok(reply)) => reply,
        other => scenario_not_reached(
            &node,
            &format!(
                "the old write did not end: {:?}",
                other.map(|result| result.is_ok())
            ),
        ),
    };
    if old_reply.is_ok() {
        scenario_not_reached(&node, "the old write was acknowledged");
    }
    for filler in fillers {
        if timeout_at(pending_deadline, filler).await.is_err() {
            scenario_not_reached(&node, "a filler write did not end");
        }
    }
    if !node
        .wait_until(Some(NEW_CONNECTION_LIMIT), |state| {
            state.pings_after_stall > 0
        })
        .await
    {
        scenario_not_reached(&node, "the client did not check its new connection");
    }

    // 5. A newer write of the same key, made after `old` failed. It must be acknowledged.
    let new_write_started = Instant::now();
    let new_reply = timeout(NEW_WRITE_LIMIT, set(&mut connection, KEY, "new")).await;
    // If the node goes back to the old connection by the time limit before the new write
    // reaches it, `old` is applied first.
    println!(
        "the new write got its answer after {:?} (the node keeps away from the old connection \
         for {STALLED_CONNECTION_HOLD:?} after it stopped reading)",
        new_write_started.elapsed()
    );
    if !matches!(new_reply, Ok(Ok(Value::Okay))) {
        scenario_not_reached(
            &node,
            &format!("the new write was not acknowledged: {new_reply:?}"),
        );
    }

    // 6. The node takes what still comes from the connection it had stopped reading.
    if !node
        .wait_until(Some(STALLED_CONNECTION_HOLD * 2), |state| state.released)
        .await
    {
        scenario_not_reached(&node, "the node did not go back to the old connection");
    }
    let settle_started = Instant::now();
    let mut bytes_seen = node.read(|state| state.bytes_from_earlier_connections);
    let mut quiet_since = Instant::now();
    while quiet_since.elapsed() < SETTLE_QUIET && settle_started.elapsed() < SETTLE_LIMIT {
        sleep(Duration::from_millis(100)).await;
        let bytes_now = node.read(|state| state.bytes_from_earlier_connections);
        if bytes_now != bytes_seen {
            bytes_seen = bytes_now;
            quiet_since = Instant::now();
        }
    }

    // 7. The key holds the last write that was acknowledged.
    let read_through_client = match timeout(READ_LIMIT, get(&mut connection, KEY)).await {
        Ok(Ok(value)) => value,
        other => scenario_not_reached(&node, &format!("the read of the key failed: {other:?}")),
    };
    let held_by_node = node.value_of_key();
    assert!(
        held_by_node.as_deref() == Some("new") && read_through_client.as_deref() == Some("new"),
        "stale value: the client was told that `new` was written, after the write of `old` \
         had failed, and the node holds {held_by_node:?} (read through the client: \
         {read_through_client:?})\n{}",
        node.report()
    );
    println!("no stale value: the node holds `new`\n{}", node.report());
    if node.read(|state| state.released_by_time_limit) {
        println!(
            "the node went back to the old connection by the time limit, before the new write \
             reached it: the client waited for the old connection to finish, or the new write \
             was late."
        );
    }
}
