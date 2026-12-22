/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import net.hasor.cobble.logging.Logger;

/**
 * Skeleton base class of {@link NetManager}. It initializes and owns the shared {@link NetConfig},
 * {@link SoContextService}, and shutdown lifecycle state.
 * <p>For {@code subscribe} and {@code subscribeEvent}, a channel ID registers directly on the
 * channel and returns {@code null} if it is unavailable. A predicate registers globally.
 * {@link SoContext} dispatches to channel subscriptions first, then global subscriptions.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see NetManager
 * @see SoContextService
 */
public abstract class AbstractNetManager implements Closeable {
    private static final Logger           logger = Logger.getLogger(AbstractNetManager.class);
    protected final      NetConfig        config;
    protected final      SoContextService context;
    protected final      AtomicBoolean    shutdown;

    /**
     * Create the manager skeleton with the given configuration and initialize the shared context.
     * @param config global network configuration
     */
    public AbstractNetManager(NetConfig config) {
        if (!(this instanceof NetManager)) {
            throw new IllegalStateException("AbstractNetManager must be extended by NetManager");
        }

        this.config = config;
        this.context = new SoContextService(config, (NetManager) this);
        this.shutdown = new AtomicBoolean(false);
    }

    /** Return the global configuration shared by all channels. */
    public NetConfig getConfig() {
        return this.config;
    }

    /** Return the shared context used by all channels and listeners. */
    public SoContext getContext() {
        return this.context;
    }

    /**
     * Subscribe to all messages emitted by the specified channel.
     * @param channelId target channel ID
     * @param listener callback invoked for each {@link PlayLoad} event
     */
    public SubscribeHolder subscribe(long channelId, PlayLoadListener listener) {
        return this.context.subscribe(channelId, listener);
    }

    /** Subscribe to matching messages across channels. */
    public SubscribeHolder subscribe(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.context.subscribe(select, listener);
    }

    /** Subscribe to application events emitted by the specified channel. */
    public SubscribeHolder subscribeEvent(long channelId, PlayLoadListener listener) {
        return this.context.subscribeEvent(channelId, listener);
    }

    /** Subscribe to matching application events across channels. */
    public SubscribeHolder subscribeEvent(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.context.subscribeEvent(select, listener);
    }

    @Override
    public void close() throws IOException {
        this.shutdown();
    }

    /** Gracefully shut down the manager, closing all channels and releasing resources. */
    public final void shutdown() throws IOException {
        if (this.shutdown.compareAndSet(false, true)) {
            // Perform shutdown.
            this.shutdown0(true);

            if (this.config.isPrintLog()) {
                logger.info("service is shutdown.");
            }
        } else {
            logger.error("service already shutdown.");
        }
    }

    /**
     * Execute the underlying shutdown logic.
     * @param now when {@code true}, indicates immediate close
     */
    protected abstract void shutdown0(boolean now) throws IOException;
}
