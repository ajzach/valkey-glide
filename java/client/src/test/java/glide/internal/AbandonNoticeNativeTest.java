/** Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0 */
package glide.internal;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import command_request.CommandRequestOuterClass.RequestType;
import connection_request.ConnectionRequestOuterClass.ConnectionRequest;
import connection_request.ConnectionRequestOuterClass.NodeAddress;
import connection_request.ConnectionRequestOuterClass.ProtocolVersion;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What the native entries of a command, a batch and a script do with a request that Java gave up,
 * called as the client calls them, against a node that only this test listens on.
 *
 * <p>The tests of the native side call copies of what its tasks do. These call the entries
 * themselves: without the mark that each request runs under, one of them fails.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
public class AbandonNoticeNativeTest {

    private static final String GIVEN_UP =
            "it was given up, or its client was closed, before it was sent";
    private static final byte[] KEY = "key".getBytes(StandardCharsets.UTF_8);
    private static final byte[] VALUE = "value".getBytes(StandardCharsets.UTF_8);

    @BeforeEach
    void setUp() {
        AsyncRegistry.reset();
    }

    /**
     * A node that owns every slot. It answers the handshake of a client and {@code CLUSTER SLOTS},
     * nothing to a {@code GET} and {@code OK} to the rest, and keeps what it got.
     */
    private static final class FakeNode implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final List<String> got = new CopyOnWriteArrayList<>();

        /** While it is set, the node keeps its reply to {@code CLUSTER SLOTS} to itself. */
        final AtomicBoolean holdsTheSlots = new AtomicBoolean(false);

        /** While it is set, the node keeps its reply to a write to itself. */
        final AtomicBoolean holdsTheWrites = new AtomicBoolean(false);

        /**
         * While it is set, the node answers a write with {@code TRYAGAIN}: the client waits more than a
         * second before it sends the write again.
         */
        final AtomicBoolean refusesTheWrites = new AtomicBoolean(false);

        FakeNode() throws IOException {
            daemon(this::accept).start();
        }

        private static Thread daemon(Runnable task) {
            Thread thread = new Thread(task, "fake-node");
            thread.setDaemon(true);
            return thread;
        }

        private void accept() {
            while (true) {
                Socket socket;
                try {
                    socket = listener.accept();
                } catch (IOException closed) {
                    return;
                }
                daemon(() -> serve(socket)).start();
            }
        }

        private void serve(Socket socket) {
            try (Socket connection = socket) {
                InputStream in = new BufferedInputStream(connection.getInputStream());
                OutputStream out = connection.getOutputStream();
                for (List<String> words = command(in); words != null; words = command(in)) {
                    got.add(String.join(" ", words));
                    out.write(reply(words.get(0)).getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                }
            } catch (IOException | InterruptedException closed) {
                // The client went away.
            }
        }

        private String reply(String name) throws InterruptedException {
            switch (name.toUpperCase(Locale.ROOT)) {
                case "PING":
                    return "+PONG\r\n";
                case "CLUSTER":
                    while (holdsTheSlots.get()) {
                        Thread.sleep(1);
                    }
                    return "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:"
                            + listener.getLocalPort()
                            + "\r\n";
                case "GET":
                    return "$-1\r\n";
                case "SET":
                case "EVALSHA":
                    if (refusesTheWrites.get()) {
                        return "-TRYAGAIN Multiple keys request during rehashing of slot\r\n";
                    }
                    while (holdsTheWrites.get()) {
                        Thread.sleep(1);
                    }
                    return "+OK\r\n";
                default:
                    return "+OK\r\n";
            }
        }

        /** The next command of the connection, as its words; {@code null} when it is closed. */
        private static List<String> command(InputStream in) throws IOException {
            String header = line(in);
            if (header == null) {
                return null;
            }
            int count = Integer.parseInt(header.substring(1));
            List<String> words = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                String length = line(in);
                if (length == null) {
                    return null;
                }
                byte[] word = new byte[Integer.parseInt(length.substring(1))];
                for (int read = 0; read < word.length; ) {
                    int more = in.read(word, read, word.length - read);
                    if (more < 0) {
                        return null;
                    }
                    read += more;
                }
                if (line(in) == null) {
                    return null;
                }
                words.add(new String(word, StandardCharsets.UTF_8));
            }
            return words;
        }

        /** The next line of the connection, without its end; {@code null} when it is closed. */
        private static String line(InputStream in) throws IOException {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            for (int next = in.read(); next >= 0; next = in.read()) {
                if (next == '\n') {
                    String text = line.toString("US-ASCII");
                    return text.endsWith("\r") ? text.substring(0, text.length() - 1) : text;
                }
                line.write(next);
            }
            return null;
        }

        /** How many times the node got the command {@code name}. */
        int got(String name) {
            int count = 0;
            for (String command : got) {
                if (command.split(" ")[0].equalsIgnoreCase(name)) {
                    count++;
                }
            }
            return count;
        }

        /**
         * A native cluster client of the node whose callers await each reply, as the client creates it
         * with {@code callerAwaitsEachReply}. With {@code lazy} it connects in its first request.
         */
        long client(boolean lazy) {
            return client(lazy, 10_000);
        }

        /** The same, with the time that the client waits for a reply, in milliseconds. */
        long client(boolean lazy, int requestTimeoutMillis) {
            ConnectionRequest request =
                    ConnectionRequest.newBuilder()
                            .addAddresses(
                                    NodeAddress.newBuilder()
                                            .setHost("127.0.0.1")
                                            .setPort(listener.getLocalPort())
                                            .build())
                            .setClusterModeEnabled(true)
                            .setProtocol(ProtocolVersion.RESP2)
                            .setRequestTimeout(requestTimeoutMillis)
                            .setCallerAwaitsEachReply(true)
                            .setLazyConnect(lazy)
                            .build();
            long client = GlideNativeBridge.createClient(request.toByteArray(), null, null);
            assertNotEquals(0L, client, "no client of the fake node");
            return client;
        }

        @Override
        public void close() throws IOException {
            listener.close();
        }
    }

    /** A request as the client registers it, with no timer of its own. */
    private static final class Request {
        final CompletableFuture<Object> future = new CompletableFuture<>();
        final long id;

        Request(long client) {
            id = AsyncRegistry.register(future, 0, client, 0L);
            assertNotEquals(0L, id);
        }

        void wasGivenUp() {
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
            assertTrue(
                    String.valueOf(failure.getCause().getMessage()).contains(GIVEN_UP),
                    String.valueOf(failure.getCause()));
        }

        /** It failed, and not because somebody gave it up: its time in the client ran out. */
        void timedOutInTheClient() {
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
            assertFalse(
                    String.valueOf(failure.getCause().getMessage()).contains(GIVEN_UP),
                    String.valueOf(failure.getCause()));
        }

        void wasAnswered() {
            assertDoesNotThrow(() -> future.get(30, TimeUnit.SECONDS));
        }

        /** Its entry failed it before it returned, and not because somebody gave it up. */
        void failedInItsEntry() {
            assertTrue(future.isCompletedExceptionally(), "its entry returned without failing it");
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
            assertFalse(
                    String.valueOf(failure.getCause().getMessage()).contains(GIVEN_UP),
                    String.valueOf(failure.getCause()));
        }
    }

    /** One of the native entries, sending something for the request {@code id} of a client. */
    private interface Entry {
        void send(long client, long id);
    }

    private static void command(long client, long id, RequestType type, byte[]... args) {
        GlideNativeBridge.executeCommandAsync(
                client, id, type.getNumber(), args, false, 0, null, true, false, 0L);
    }

    /**
     * The entry of a command, asking for the reply or the error of each node apart, as the client
     * does for a command with partial results.
     */
    private static void commandWithPartialResults(
            long client, long id, RequestType type, byte[]... args) {
        GlideNativeBridge.executeCommandAsync(
                client, id, type.getNumber(), args, false, 0, null, true, true, 0L);
    }

    private static void batch(long client, long id, RequestType type, byte[]... args) {
        GlideNativeBridge.executeBatchAsync(
                client,
                id,
                new int[] {type.getNumber()},
                new byte[][][] {args},
                false,
                true,
                0,
                false,
                false,
                false,
                0,
                null,
                true,
                0L);
    }

    private static void script(long client, long id) {
        GlideNativeBridge.executeScriptAsync(
                client,
                id,
                "0123456789abcdef0123456789abcdef01234567",
                new byte[][] {KEY},
                new byte[][] {VALUE},
                false,
                0,
                null,
                true);
    }

    @Test
    void aWriteThatJavaGaveUpBeforeItsTaskHadItsTurnIsNotSent() throws Exception {
        Entry[] entries = {
            (client, id) -> command(client, id, RequestType.Set, KEY, VALUE),
            (client, id) -> batch(client, id, RequestType.Set, KEY, VALUE),
            AbandonNoticeNativeTest::script,
            (client, id) -> commandWithPartialResults(client, id, RequestType.Set, KEY, VALUE),
        };
        try (FakeNode node = new FakeNode()) {
            long client = node.client(false);
            try {
                for (int entry = 0; entry < entries.length; entry++) {
                    Request request = new Request(client);
                    GlideNativeBridge.abandonRequest(client, request.id);
                    entries[entry].send(client, request.id);
                    request.wasGivenUp();
                    assertEquals(0, node.got("SET"), "entry " + entry);
                    assertEquals(0, node.got("EVALSHA"), "entry " + entry);
                }

                // A write that nobody gave up is sent.
                Request sent = new Request(client);
                command(client, sent.id, RequestType.Set, KEY, VALUE);
                sent.wasAnswered();
                assertEquals(1, node.got("SET"));

                // Nor is one that asks for partial results kept back.
                Request apart = new Request(client);
                commandWithPartialResults(client, apart.id, RequestType.Set, KEY, VALUE);
                apart.wasAnswered();
                assertEquals(2, node.got("SET"));
            } finally {
                GlideNativeBridge.closeClient(client);
            }
        }
    }

    @Test
    void aReadOfKeysIsSentEvenIfJavaGaveItUp() throws Exception {
        try (FakeNode node = new FakeNode()) {
            long client = node.client(false);
            try {
                // A read of keys runs under no mark: nothing on its way looks at the notice.
                Request get = new Request(client);
                GlideNativeBridge.abandonRequest(client, get.id);
                command(client, get.id, RequestType.Get, KEY);
                get.wasAnswered();

                Request gets = new Request(client);
                GlideNativeBridge.abandonRequest(client, gets.id);
                batch(client, gets.id, RequestType.Get, KEY);
                gets.wasAnswered();
                assertEquals(2, node.got("GET"));
            } finally {
                GlideNativeBridge.closeClient(client);
            }
        }
    }

    @Test
    void aRequestThatTimedOutInTheClientLeavesNothingBehind() throws Exception {
        Entry command = (client, id) -> command(client, id, RequestType.Set, KEY, VALUE);
        Entry batch = (client, id) -> batch(client, id, RequestType.Set, KEY, VALUE);
        Entry script = AbandonNoticeNativeTest::script;
        // A node that keeps its reply: the request ends when its time in the client runs out.
        timesOutAndLeavesNothingBehind("the command, reply kept", command, false);
        timesOutAndLeavesNothingBehind("the batch, reply kept", batch, false);
        timesOutAndLeavesNothingBehind("the script, reply kept", script, false);
        // A node that answers TRYAGAIN: the client is waiting to send the request again when its
        // time runs out, so no connection is waiting for a reply and the client always gives the
        // request up by itself. A batch is not sent again, so it has no such wait.
        timesOutAndLeavesNothingBehind("the command, sent again later", command, true);
        timesOutAndLeavesNothingBehind("the script, sent again later", script, true);
    }

    private static void timesOutAndLeavesNothingBehind(String what, Entry entry, boolean refused)
            throws Exception {
        try (FakeNode node = new FakeNode()) {
            long client = node.client(false, 300);
            try {
                // Java never says that it gave the request up.
                AtomicBoolean inTheWay = refused ? node.refusesTheWrites : node.holdsTheWrites;
                inTheWay.set(true);
                Request request = new Request(client);
                entry.send(client, request.id);
                request.timedOutInTheClient();
                inTheWay.set(false);

                // Were the request still given up in the client, a write with its id would not
                // be sent. Java never uses an id twice: the test does, to see what the client
                // kept.
                int sets = node.got("SET");
                command(client, request.id, RequestType.Set, KEY, VALUE);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (node.got("SET") == sets) {
                    assertTrue(System.nanoTime() < deadline, what + " left its request given up");
                    Thread.sleep(2);
                }
            } finally {
                GlideNativeBridge.closeClient(client);
            }
        }
    }

    @Test
    void aRequestThatItsEntryFailedLeavesNothingBehind() throws Exception {
        // Each of these fails in its entry, on the thread of its caller, before a task is made
        // for it: an argument that is null, and a batch of a request type that is none.
        Entry command = (client, id) -> command(client, id, RequestType.Set, KEY, null);
        Entry batch = (client, id) -> batch(client, id, RequestType.Set, KEY, null);
        Entry noSuchRequest = (client, id) -> batch(client, id, RequestType.InvalidRequest, KEY, VALUE);
        failsInItsEntryAndLeavesNothingBehind("the command with a null argument", command);
        failsInItsEntryAndLeavesNothingBehind("the batch with a null argument", batch);
        failsInItsEntryAndLeavesNothingBehind("the batch of no request type", noSuchRequest);
    }

    private static void failsInItsEntryAndLeavesNothingBehind(String what, Entry entry)
            throws Exception {
        try (FakeNode node = new FakeNode()) {
            long client = node.client(false);
            try {
                // The timer of Java ran out while the entry was at work: the client was told
                // that the request is given up, and then the entry fails it.
                Request request = new Request(client);
                GlideNativeBridge.abandonRequest(client, request.id);
                entry.send(client, request.id);
                request.failedInItsEntry();

                // Were the request still given up in the client, a write with its id would not
                // be sent. Java never uses an id twice: the test does, to see what the client
                // kept.
                int sets = node.got("SET");
                command(client, request.id, RequestType.Set, KEY, VALUE);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (node.got("SET") == sets) {
                    assertTrue(System.nanoTime() < deadline, what + " left its request given up");
                    Thread.sleep(2);
                }
            } finally {
                GlideNativeBridge.closeClient(client);
            }
        }
    }

    @Test
    void aRequestThatJavaGaveUpAfterItsTaskStartedOnItIsStoppedByItsMark() throws Exception {
        Entry[] entries = {
            (client, id) -> command(client, id, RequestType.Set, KEY, VALUE),
            (client, id) -> batch(client, id, RequestType.Set, KEY, VALUE),
            AbandonNoticeNativeTest::script,
            (client, id) -> commandWithPartialResults(client, id, RequestType.Set, KEY, VALUE),
        };
        for (int entry = 0; entry < entries.length; entry++) {
            // Each entry with a node and a lazy client of its own: the first request of a lazy
            // client connects, so the node saw CLUSTER SLOTS only once the task of that request
            // had its turn and started on it.
            try (FakeNode node = new FakeNode()) {
                node.holdsTheSlots.set(true);
                long client = node.client(true);
                try {
                    assertEquals(0, node.got("CLUSTER"), "the client is not connected yet");
                    Request request = new Request(client);
                    entries[entry].send(client, request.id);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (node.got("CLUSTER") == 0) {
                        assertTrue(System.nanoTime() < deadline, "entry " + entry + " did not start");
                        Thread.sleep(2);
                    }

                    // Now Java leaves. The client finishes connecting all the same, and nothing
                    // of the request is sent: from here on it is its mark that stops it.
                    GlideNativeBridge.abandonRequest(client, request.id);
                    node.holdsTheSlots.set(false);
                    request.wasGivenUp();
                    assertEquals(0, node.got("SET"), "entry " + entry);
                    assertEquals(0, node.got("EVALSHA"), "entry " + entry);

                    // What the caller does next finds the client connected, and is sent.
                    Request next = new Request(client);
                    command(client, next.id, RequestType.Set, KEY, VALUE);
                    next.wasAnswered();
                    assertEquals(1, node.got("SET"), "after entry " + entry);
                } finally {
                    GlideNativeBridge.closeClient(client);
                }
            }
        }
    }

    @Test
    void aWriteOnItsWayWhenItsClientIsClosedIsNotSent() throws Exception {
        // Another client stays open, on a node of its own: while one is, Java keeps the
        // timers of the requests of a client that it closed.
        try (FakeNode node = new FakeNode();
                FakeNode other = new FakeNode()) {
            long open = other.client(false);
            node.holdsTheSlots.set(true);
            long client = node.client(true);
            boolean closed = false;
            try {
                // The write is on its way: its task has the client, which is connecting.
                Request request = new Request(client);
                command(client, request.id, RequestType.Set, KEY, VALUE);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (node.got("CLUSTER") == 0) {
                    assertTrue(System.nanoTime() < deadline, "the write did not start");
                    Thread.sleep(2);
                }

                // Java closes the client. The task goes on with its copy of it. The timer of
                // the request runs out after that, and its notice finds no client to tell.
                GlideNativeBridge.closeClient(client);
                closed = true;
                GlideNativeBridge.abandonRequest(client, request.id);
                node.holdsTheSlots.set(false);

                // The client finishes connecting all the same, and the write is not sent.
                request.wasGivenUp();
                assertEquals(0, node.got("SET"));

                // The client that stays open is as it was.
                Request next = new Request(open);
                command(open, next.id, RequestType.Set, KEY, VALUE);
                next.wasAnswered();
                assertEquals(1, other.got("SET"));
            } finally {
                if (!closed) {
                    GlideNativeBridge.closeClient(client);
                }
                GlideNativeBridge.closeClient(open);
            }
        }
    }
}
