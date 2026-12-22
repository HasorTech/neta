/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;

/** Writable notifications track the pipeline entrance without owning any messages. */
final class WritableNotifications {
    private static final Logger                        logger = Logger.getLogger(WritableNotifications.class);
    private final        NetChannel                    owner;
    private final        BooleanSupplier               available;
    private              boolean                       closed;
    private              List<BasicFuture<NetChannel>> writableWaiters;

    WritableNotifications(NetChannel owner, BooleanSupplier available) {
        this.owner = owner;
        this.available = available;
    }

    synchronized boolean isWritable() {
        return !this.closed && this.available.getAsBoolean();
    }

    void signalSendCapacity() {
        List<BasicFuture<NetChannel>> ready;
        synchronized (this) {
            ready = takeWritableWaiters();
        }
        completeWaiters(ready);
    }

    private synchronized boolean isOutputClosed() {
        return this.closed || this.owner != null && (this.owner.isClose() || this.owner.isOutputClosed());
    }

    Future<NetChannel> whenWritable() {
        BasicFuture<NetChannel> result = new WritableFuture(this);
        boolean fail;
        synchronized (this) {
            fail = this.isOutputClosed();
            if (!fail && !this.isWritable()) {
                if (this.writableWaiters == null) {
                    this.writableWaiters = new ArrayList<>();
                }

                this.writableWaiters.add(result);
                return result;
            }
        }

        if (fail) {
            result.failed(new SoCloseException("the channel is closed."));
        } else {
            result.completed(this.owner);
        }
        return result;
    }

    void closeWritableWaiters() {
        List<BasicFuture<NetChannel>> waiting;
        synchronized (this) {
            this.closed = true;
            waiting = this.writableWaiters;
            this.writableWaiters = null;
        }

        completeWaiters(waiting);
    }

    private List<BasicFuture<NetChannel>> takeWritableWaiters() {
        if (this.writableWaiters == null || !this.isWritable()) {
            return null;
        }

        List<BasicFuture<NetChannel>> ready = this.writableWaiters;
        this.writableWaiters = null;
        return ready;
    }

    private void completeWaiters(List<BasicFuture<NetChannel>> waiting) {
        if (waiting == null) {
            return;
        }

        for (BasicFuture<NetChannel> future : waiting) {
            try {
                // A previous listener may close the output while the list is detached.

                if (this.isOutputClosed()) {
                    future.failed(new SoCloseException("the channel is closed."));
                } else {
                    future.completed(this.owner);
                }
            } catch (Throwable failure) {
                logger.error("send writable listener failed.", failure);
            }
        }
    }

    private static final class WritableFuture extends BasicFuture<NetChannel> {
        private volatile WritableNotifications context;

        private WritableFuture(WritableNotifications context) {
            this.context = context;
        }

        @Override
        public boolean completed(NetChannel result) {
            try {
                return super.completed(result);
            } finally {
                detach();
            }
        }

        @Override
        public boolean failed(Throwable cause) {
            try {
                return super.failed(cause);
            } finally {
                detach();
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            try {
                return super.cancel(mayInterruptIfRunning);
            } finally {
                detach();
            }
        }

        private void detach() {
            // User listeners may throw Error before final listeners run.
            WritableNotifications previous = this.context;
            this.context = null;
            if (previous != null) {
                synchronized (previous) {
                    if (previous.writableWaiters != null) {
                        previous.writableWaiters.remove(this);
                    }
                }
            }
        }
    }

}
