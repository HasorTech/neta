/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.Closeable;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import net.hasor.cobble.function.Release;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ReferenceHolder;

/** Ordered message or event subscriptions for one channel or the whole context. */
final class SoSubscriptions {
    // Keep subscription failures in the context's existing log category.
    private static final Logger  logger = Logger.getLogger(SoContextService.class);
    private static final Entry[] EMPTY  = new Entry[0];

    // Copy on registration changes only. A null array permanently closes this scope.
    private volatile Entry[] entries = EMPTY;

    synchronized SubscribeHolder add(Predicate<PlayLoad> select, PlayLoadListener listener) {
        if (listener == null || this.entries == null) {
            return null;
        }
        Entry entry = new Entry(select, listener);
        Entry[] next = Arrays.copyOf(this.entries, this.entries.length + 1);
        next[next.length - 1] = entry;
        this.entries = next;
        return entry;
    }

    private synchronized void remove(Entry entry) {
        Entry[] current = this.entries;
        if (current == null) {
            return;
        }
        for (int i = 0; i < current.length; i++) {
            if (current[i] == entry) {
                Entry[] next = current.length == 1 ? EMPTY : Arrays.copyOf(current, current.length - 1);
                System.arraycopy(current, i + 1, next, i, next.length - i);
                this.entries = next;
                return;
            }
        }
    }

    synchronized void close() {
        // Already submitted asynchronous deliveries finish. Explicit unsubscribe cancels them.
        this.entries = null;
    }

    boolean isEmpty() {
        Entry[] current = this.entries;
        return current == null || current.length == 0;
    }

    private Entry[] snapshot() {
        Entry[] current = this.entries;
        return current == null ? EMPTY : current;
    }

    private static String prefix(PlayLoad data) {
        String direction = data.isInbound() ? "rcv" : data.isOutbound() ? "snd" : "event";
        return direction + "(" + data.getSource().getChannelId() + ") ";
    }

    private static void unconsumed(PlayLoad data) {
        if (!data.isEvent() && logger.isDebugEnabled()) {
            logger.debug(prefix(data) + "There are no program at the tail of the ProtoStackChain, Skipping event: " + data.getData());
        }
    }

    static Delivery capture(PlayLoad message, SoSubscriptions local, SoSubscriptions global, boolean ownedOutput) {
        Entry[] first = local == null ? EMPTY : local.snapshot();
        Entry[] second = global.snapshot();
        if (first.length == 0 && second.length == 0) {
            unconsumed(message);
            if ((message.isInbound() || ownedOutput) && message.isSuccess()) {
                SoUtils.release(message.getData());
            }
            return null;
        }
        return new Delivery(message, first, second, ownedOutput);
    }

    /** One publication owns one queue slot, irrespective of the number of listeners. */
    static final class Delivery {
        private final Entry[]                 local;
        private final Entry[]                 global;
        private final PlayLoad                message;
        private final Object                  resource;
        private       boolean                 claimed;
        private       CompletableFuture<Void> delivered;

        CompletableFuture<Void> whenDelivered() {
            if (this.delivered == null) {
                this.delivered = new CompletableFuture<>();
            }
            return this.delivered.copy();
        }

        void finish() {
            if (this.delivered != null) {
                this.delivered.complete(null);
            }
        }

        Delivery(PlayLoad message, Entry[] local, Entry[] global, boolean ownedOutput) {
            this.local = local;
            this.global = global;
            Object data = message.isEvent() ? message.getEvent().getData() : message.getData();
            // Incoming messages and detached virtual fragments carry ownership. Events are borrowed.
            if (!message.isInbound() && !ownedOutput && data instanceof ReferenceHolder holder) {
                data = holder.retain();
                if (message.isEvent()) {
                    SoEvent event = message.getEvent();
                    message = PlayLoadObject.ofEvent(SoEventObject.of(event.getSource(), event.getEventType(), data));
                } else {
                    message = PlayLoadObject.of(message.getSource(), data, false, true);
                }
                this.resource = data;
            } else if ((message.isInbound() || ownedOutput) && (data instanceof ReferenceHolder || data instanceof Release || data instanceof Closeable)) {
                this.resource = data;
            } else {
                this.resource = null;
            }
            this.message = message;
            if (this.resource != null) {
                for (Entry entry : local) {
                    entry.track(this);
                }
                for (Entry entry : global) {
                    entry.track(this);
                }
            }
        }

        private synchronized boolean claim() {
            if (this.claimed) {
                return false;
            }
            this.claimed = true;
            if (this.resource != null) {
                for (Entry entry : this.local) {
                    entry.removePending(this);
                }
                for (Entry entry : this.global) {
                    entry.removePending(this);
                }
            }
            return true;
        }

        void cancelIfUnobserved() {
            for (Entry entry : this.local) {
                if (entry.active) {
                    return;
                }
            }
            for (Entry entry : this.global) {
                if (entry.active) {
                    return;
                }
            }
            this.discard();
        }

        void discard() {
            if (this.claim()) {
                SoUtils.release(this.resource);
            }
        }

        void deliver() {
            if (!this.claim()) {
                return;
            }
            boolean delivered = false;
            try {
                for (Entry entry : this.local) {
                    delivered |= entry.invoke(this.message);
                }
                for (Entry entry : this.global) {
                    delivered |= entry.invoke(this.message);
                }
            } finally {
                if (!delivered) {
                    unconsumed(this.message);
                }
                if (!delivered || !this.message.isInbound()) {
                    SoUtils.release(this.resource);
                }
            }
        }
    }

    private final class Entry implements SubscribeHolder {
        private final    Predicate<PlayLoad> select;
        private final    PlayLoadListener    listener;
        private volatile boolean             active = true;
        private          Delivery            firstPending;
        private          Set<Delivery>       pending;

        Entry(Predicate<PlayLoad> select, PlayLoadListener listener) {
            this.select = select;
            this.listener = listener;
        }

        private synchronized void track(Delivery delivery) {
            if (this.active) {
                if (this.firstPending == null) {
                    this.firstPending = delivery;
                    return;
                }
                if (this.pending == null) {
                    this.pending = Collections.newSetFromMap(new IdentityHashMap<>());
                }
                this.pending.add(delivery);
            }
        }

        private synchronized void removePending(Delivery delivery) {
            if (this.firstPending == delivery) {
                this.firstPending = null;
            } else if (this.pending != null) {
                this.pending.remove(delivery);
            }
        }

        @Override
        public void unSubscribe() {
            this.active = false;
            SoSubscriptions.this.remove(this);
            Delivery first;
            Set<Delivery> removed;
            synchronized (this) {
                first = this.firstPending;
                this.firstPending = null;
                removed = this.pending;
                this.pending = null;
            }
            if (first != null) {
                first.cancelIfUnobserved();
            }
            if (removed != null) {
                removed.forEach(Delivery::cancelIfUnobserved);
            }
        }

        private boolean invoke(PlayLoad message) {
            boolean invoked = false;
            try {
                if (!this.active || this.select != null && !this.select.test(message)) {
                    return false;
                }
                // A predicate may unsubscribe this listener.
                if (!this.active) {
                    return false;
                }
                invoked = true;
                this.listener.onEvent(message);
                return true;
            } catch (Throwable failure) {
                logger.error(prefix(message) + "dispatch failed: " + failure.getMessage(), failure);
                return invoked;
            }
        }
    }
}
