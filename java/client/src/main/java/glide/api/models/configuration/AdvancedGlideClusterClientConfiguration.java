/** Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0 */
package glide.api.models.configuration;

import glide.api.GlideClusterClient;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

/**
 * Represents advanced configuration settings for a Cluster {@link GlideClusterClient} used in
 * {@link GlideClusterClientConfiguration}.
 *
 * @example
 *     <pre>{@code
 * AdvancedGlideClusterClientConfiguration config = AdvancedGlideClusterClientConfiguration.builder()
 *     .connectionTimeout(500)
 *     .tlsAdvancedConfiguration(
 *        TlsAdvancedConfiguration.builder().useInsecureTLS(false).build())
 *     .refreshTopologyFromInitialNodes(true)
 *     .periodicChecks(PeriodicChecksStatus.DISABLED)
 *     // or: .periodicChecks(PeriodicChecksManualInterval.builder().durationInSec(30).build())
 *     .build();
 * }</pre>
 */
@Getter
@SuperBuilder
@ToString
public class AdvancedGlideClusterClientConfiguration extends AdvancedBaseClientConfiguration {

    /**
     * Enables refreshing the cluster topology using only the initial nodes.
     *
     * <p>When this option is enabled, all topology updates (both the periodic checks and on-demand
     * refreshes triggered by topology changes) will query only the initial nodes provided when
     * creating the client, rather than using the internal cluster view.
     *
     * <p>If not set, defaults to {@code false} (uses internal cluster view for topology refresh).
     */
    @Builder.Default private final boolean refreshTopologyFromInitialNodes = false;

    /**
     * Configuration for the periodic topology checks. These checks evaluate changes in the cluster's
     * topology, triggering a slot refresh when detected. Periodic checks ensure a quick and efficient
     * process by querying a limited number of nodes.
     *
     * <p>Can be either a {@link PeriodicChecksStatus} or a {@link PeriodicChecksManualInterval}.
     *
     * <p>Defaults to {@link PeriodicChecksStatus#ENABLED_DEFAULT_CONFIGS}.
     */
    @Builder.Default
    private final PeriodicChecksConfig periodicChecks = PeriodicChecksStatus.ENABLED_DEFAULT_CONFIGS;

    // DRAFT: a prototype to measure with. The wording of this contract is under review.
    /**
     * Declares that the code using this client never relies on a read being served after an earlier
     * command of the same client whose {@link java.util.concurrent.CompletableFuture} has not
     * completed successfully yet. The only read affected today is an <code>mget</code> with keys of
     * several hash slots, which may reach the servers before those pending commands.
     *
     * <p>With this set, the client sends such an <code>mget</code> straight to the connection of each
     * node. It does not wait for its turn in the queue in which the client otherwise keeps the order
     * of the commands that were not answered yet.
     *
     * <p>What it breaks is sending a write without waiting for its future and reading afterwards. The
     * read can return the value from before the write, and nothing reports it: no exception is
     * thrown.
     *
     * <pre>{@code
     * client.set("a", "new"); // the future is not waited for
     * String[] values = client.mget(new String[] {"a", "b"}).get();
     * // values[0] may be the value "a" had before the set
     * }</pre>
     *
     * <p>Waiting for the write first keeps the order, either with <code>
     * client.set("a", "new").get()</code> or by chaining the read with <code>thenCompose</code>. A
     * future that completed with an exception does not count as waited for.
     *
     * <p>A {@link glide.api.models.exceptions.TimeoutException} of the client keeps the order as
     * well: what the client had not sent of the write by then is never sent, and what it had sent
     * went out before anything that is sent after the exception. That does not hold for a caller that
     * stops waiting on its own, with <code>get(timeout, unit)</code>, <code>orTimeout</code>, <code>
     * completeOnTimeout</code> or <code>cancel</code> on the future. The client does not know that
     * the caller left: the write may still reach the server later, so a read made meanwhile can
     * return the old value, and the write be applied afterwards.
     *
     * <p>Closing the client keeps the order as well: a write that the client had not sent when it was
     * closed is not sent afterwards. The error that answers it is a {@link
     * glide.api.models.exceptions.RequestException} that says the request was not sent because it was
     * given up, or its client was closed, before it was sent. A write that the client had sent and
     * that still waited for its reply ends as it would have: with that reply, or with its error. If
     * the client would have had to send it again, or to another node, or if only a part of it was
     * sent, it ends with a {@link glide.api.models.exceptions.RequestException} that says that what
     * was sent may have taken effect and that the rest is not sent. Neither of the two exceptions is
     * a timeout. A read of keys that was on its way may still be sent.
     *
     * <p>Those answers reach the caller while another client of the process is still open. When the
     * last one is closed, the futures of the requests that were still on their way are never
     * completed, with this option or without it. With this option, a write that the client had not
     * sent when it was closed is not sent, whether or not another client is still open.
     *
     * <p>It has no effect on a client with client-side caching, and an <code>mget</code> inside a
     * batch is not affected.
     *
     * <p>If not set, defaults to {@code false}.
     */
    @Builder.Default private final boolean callerAwaitsEachReply = false;
}
