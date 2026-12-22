/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.net.SocketAddress;
import java.util.function.Predicate;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * Central service context that manages all {@link NetChannel} and {@link NetListen} instances.
 * <p>It is owned by {@link NetManager} and exposes a unified runtime entry point to channels,
 * listeners, and external business code.</p>
 * <p>Callers can use it to read global configuration and the buffer allocator, query connection
 * state by channel ID, or subscribe to {@link PlayLoad} events on the event bus.</p>
 * <p>For both messages and events, the ID overloads register on the channel returned by
 * {@link #findChannel(long)}. The predicate overloads register globally. Matching subscriptions
 * are dispatched in registration order within each scope, channel first, then global.
 * Filters and listeners run asynchronously in publication order per channel.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public interface SoContext {
    /**
     * Return the global configuration used by the current context.
     * <p>This is the configuration object chosen when {@link NetManager} was created, including
     * shared parameters such as thread counts, buffers, timeouts, and logging options.</p>
     */
    NetConfig getConfig();

    /**
     * Return the default {@link ByteBufAllocator} used by the current context.
     * <p>Channels reuse this allocator when creating read and write buffers. Application code may
     * also use the same allocator when it needs to allocate buffers directly, keeping memory usage
     * consistent with the runtime.</p>
     */
    ByteBufAllocator getByteBufAllocator();

    /**
     * Return the currently recorded remote address of the specified channel.
     * @param channelId target channel ID
     * @return the remote address, or {@code null} if the channel does not exist
     */
    SocketAddress getRemoteAddress(long channelId);

    /**
     * Return whether the specified channel is no longer usable.
     * <p>This method returns {@code true} when the channel does not exist or has already entered a
     * closed state.</p>
     * @param channelId target channel ID
     * @return {@code true} if the channel is missing or closed
     */
    boolean isClose(long channelId);

    /** Return true if transport input or the receive pipeline has ended, or the channel is missing or closed. */
    default boolean isInputClosed(long channelId) {
        SoChannel<?> channel = this.findChannel(channelId);
        return channel == null || channel.isInputClosed();
    }

    /** Return true if output has ended, or the channel is missing or closed. */
    default boolean isOutputClosed(long channelId) {
        SoChannel<?> channel = this.findChannel(channelId);
        return channel == null || channel.isOutputClosed();
    }

    /** Return true if the channel exists with exactly one direction closed. */
    default boolean isHalfClosed(long channelId) {
        SoChannel<?> channel = this.findChannel(channelId);
        return channel != null && channel.isHalfClosed();
    }

    /**
     * Find the channel object registered in the current context by channel ID.
     * @param channelId target channel ID
     * @return the matching {@link SoChannel}, or {@code null} if none exists
     */
    SoChannel<?> findChannel(long channelId);

    /**
     * Return the {@link NetManager} that owns the current context.
     * <p>Callers can use it to create connections, bind listeners, or trigger overall shutdown.</p>
     */
    NetManager getNetManager();

    /**
     * Subscribe to messages on the specified channel asynchronously.
     * @param channelId target channel ID
     * @param listener message listener
     * @return subscription handle, or {@code null} if the channel is unavailable or the listener is null
     */
    SubscribeHolder subscribe(long channelId, PlayLoadListener listener);

    /**
     * Subscribe to messages across all channels using a custom filter.
     * <p>Whenever a new
     * {@link PlayLoad} is published, the context first evaluates {@code select}; only events for
     * which it returns {@code true} are delivered to the listener.</p>
     * @param select event selection predicate
     * @param listener event listener; returns {@code null} when the listener is {@code null}
     * @return subscription handle that can later be used to unsubscribe
     */
    SubscribeHolder subscribe(Predicate<PlayLoad> select, PlayLoadListener listener);

    /**
     * Observe application events from the specified channel asynchronously.
     * @return subscription handle, or {@code null} if the channel is unavailable or the listener is null
     */
    SubscribeHolder subscribeEvent(long channelId, PlayLoadListener listener);

    /** Observe application events that match the predicate. Delivery is asynchronous. */
    SubscribeHolder subscribeEvent(Predicate<PlayLoad> select, PlayLoadListener listener);

}
