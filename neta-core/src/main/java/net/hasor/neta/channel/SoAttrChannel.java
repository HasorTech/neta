/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;

/**
 * Attributes and local registrations owned by one channel or listening endpoint.
 * Matching local subscriptions are dispatched in registration order before context subscriptions.
 * Closing the endpoint detaches both sets of local subscriptions.
 * <p>Subclasses must implement the remaining abstract members of {@link SoChannel}, including
 * lifecycle, address information, context access, and close semantics.</p>
 * @param <T> result type of the Future returned by {@link SoChannel#close()}
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SoChannel
 */
public abstract class SoAttrChannel<T> implements SoChannel<T> {
    private final Map<String, Object> attributes     = new ConcurrentHashMap<>();
    final         SoSubscriptions     listeners      = new SoSubscriptions();
    final         SoSubscriptions     eventListeners = new SoSubscriptions();

    final SoEventQueue notifications = new SoEventQueue();

    /**
     * Complete after the notifications already published on this channel have been delivered or cancelled.
     * Later publications do not extend this fence. Never block a worker waiting for it.
     * @return a future independent of the transport close future
     */
    public final CompletableFuture<Void> whenEventsDelivered() {
        return this.notifications.whenDelivered();
    }

    final void closeSubscriptions() {
        this.listeners.close();
        this.eventListeners.close();
    }

    /**
     * Set a named attribute on the current channel.
     * @param key attribute name
     * @param value attribute value
     */
    @Override
    public void setAttribute(String key, Object value) {
        if (value == null) {
            this.attributes.remove(key);
        } else {
            this.attributes.put(key, value);
        }
    }

    /**
     * Read a named attribute from the current channel.
     * @param key attribute name
     * @return attribute value, or {@code null} if none exists
     */
    @Override
    public Object getAttribute(String key) {
        return this.attributes.get(key);
    }

    @Override
    public SubscribeHolder subscribe(PlayLoadListener listener) {
        return this.subscribe(null, listener);
    }

    @Override
    public SubscribeHolder subscribe(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.listeners.add(select, listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(PlayLoadListener listener) {
        return this.subscribeEvent(null, listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.eventListeners.add(select, listener);
    }
}
