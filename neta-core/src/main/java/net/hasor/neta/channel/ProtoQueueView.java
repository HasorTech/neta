/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import net.hasor.neta.channel.data.*;

class ProtoQueueView implements ProtoRcvQueue<Object>, ProtoSndQueue<Object> {
    private final ProtoQueue<Object>  queue;
    private       Runnable            writableCallback;
    private       ProtoContextService slotContext;

    public ProtoQueueView(int capacity) {
        this(new ProtoQueue<>(capacity));
    }

    ProtoQueueView(ProtoQueue<Object> queue) {
        this.queue = queue;
    }

    public void onRecoveredWritable(Runnable callback) {
        this.writableCallback = callback;
    }

    void bindSlotRecovery(ProtoContextService context, boolean upstream) {
        if (this.queue.getCapacity() == Integer.MAX_VALUE) {
            return;
        }

        this.slotContext = context;
        if (upstream) {
            this.onRecoveredWritable(() -> context.registerRecovery(true));
        }
    }

    public void clearAndClose() {
        this.queue.clearAndRelease();
    }

    @Override
    public int getCapacity() {
        return this.queue.getCapacity();
    }

    @Override
    public int queueSize() {
        return this.queue.queueSize();
    }

    @Override
    public int slotSize() {
        return this.queue.slotSize();
    }

    @Override
    public boolean offerMessage(Object[] offerList) {
        return this.queue.offerMessage(offerList);
    }

    @Override
    public boolean offerMessage(List<Object> offerList) {
        return this.queue.offerMessage(offerList);
    }

    @Override
    public boolean offerMessage(Object offerMessage) {
        return this.queue.offerMessage(offerMessage);
    }

    @Override
    public boolean offerMessage(ProtoRcvQueue<Object> offerList) {
        return this.queue.offerMessage(offerList);
    }

    @Override
    public Object takeMessage() {
        if (this.queue.getCapacity() == Integer.MAX_VALUE) {
            return this.queue.takeMessage();
        }
        return this.releaseSlots(this.queue::takeMessage);
    }

    @Override
    public List<Object> takeMessage(int cnt) {
        if (this.queue.getCapacity() == Integer.MAX_VALUE) {
            return this.queue.takeMessage(cnt);
        }
        return this.releaseSlots(() -> this.queue.takeMessage(cnt));
    }

    @Override
    public Object[] takeMessageToArray(int cnt) {
        if (this.queue.getCapacity() == Integer.MAX_VALUE) {
            return this.queue.takeMessageToArray(cnt);
        }
        return this.releaseSlots(() -> this.queue.takeMessageToArray(cnt));
    }

    @Override
    public List<Object> peekMessage(int cnt) {
        return this.queue.peekMessage(cnt);
    }

    @Override
    public Object peekMessage() {
        return this.queue.peekMessage();
    }

    @Override
    public void peekEachMessage(Consumer<? super Object> consumer) {
        this.queue.peekEachMessage(consumer);
    }

    @Override
    public void peekEachMessage(int startIndex, Consumer<? super Object> consumer) {
        this.queue.peekEachMessage(startIndex, consumer);
    }

    @Override
    public void skipMessage(int cnt) {
        this.releaseSlots(() -> {
            this.queue.skipMessage(cnt);
            return null;
        });
    }

    @Override
    public void drainToQueue(String key, int cnt) {
        this.queue.drainToQueue(key, cnt);
    }

    @Override
    public void drainToQueue(String key, int cnt, Predicate<Object> predicate) {
        this.queue.drainToQueue(key, cnt, predicate);
    }

    @Override
    public List<String> queueNames() {
        return this.queue.queueNames();
    }

    @Override
    public boolean hasQueue(String key) {
        return this.queue.hasQueue(key);
    }

    @Override
    public void discard(String key) {
        this.releaseSlots(() -> {
            this.queue.discard(key);
            return null;
        });
    }

    @Override
    public ProtoRcvQueueView<Object> queueView(String key) {
        ProtoRcvQueueView<Object> view = this.queue.queueView(key);
        return this.queue.getCapacity() == Integer.MAX_VALUE ? view : new ReceiveView(view);
    }

    @Override
    public ProtoSndQueueView<Object> subQueue(String key) {
        ProtoSndQueueView<Object> view = this.queue.subQueue(key);
        return this.queue.getCapacity() == Integer.MAX_VALUE ? view : new SendView(view);
    }

    @Override
    public List<String> subKeys() {
        return this.queue.subKeys();
    }

    @Override
    public boolean hasSub(String key) {
        return this.queue.hasSub(key);
    }

    private <T> T releaseSlots(Supplier<T> consume) {
        ProtoContextService context = this.slotContext;
        if (context == null || Thread.holdsLock(context.getChannel())) {
            boolean wasFull = this.queue.wasFull();
            try {
                return consume.get();
            } finally {
                if (this.fireWritableIfRecovered(wasFull) && context != null && !ProtoContextService.isInPipeline((NetChannel) context.getChannel())) {
                    context.scheduleReceiveRecovery();
                }
            }
        }

        // Serialize a consumer's removal with the pipeline. Wake it after leaving the lock.
        boolean recovered = false;
        try {
            synchronized (context.getChannel()) {
                boolean wasFull = this.queue.wasFull();
                try {
                    return consume.get();
                } finally {
                    recovered = this.fireWritableIfRecovered(wasFull);
                }
            }
        } finally {
            if (recovered) {
                context.scheduleReceiveRecovery();
            }
        }
    }

    private boolean fireWritableIfRecovered(boolean wasFull) {
        if (!wasFull || !this.queue.hasSlot()) {
            return false;
        }
        if (this.writableCallback != null) {
            this.writableCallback.run();
        }
        return true;
    }

    private final class ReceiveView implements ProtoRcvQueueView<Object> {
        private final ProtoRcvQueueView<Object> delegate;

        private ReceiveView(ProtoRcvQueueView<Object> delegate) {
            this.delegate = delegate;
        }

        @Override
        public String getKey() {
            return this.delegate.getKey();
        }

        @Override
        public int queueSize() {
            return this.delegate.queueSize();
        }

        @Override
        public Object takeMessage() {
            return releaseSlots(this.delegate::takeMessage);
        }

        @Override
        public List<Object> takeMessage(int cnt) {
            return releaseSlots(() -> this.delegate.takeMessage(cnt));
        }

        @Override
        public Object[] takeMessageToArray(int cnt) {
            return releaseSlots(() -> this.delegate.takeMessageToArray(cnt));
        }

        @Override
        public Object peekMessage() {
            return this.delegate.peekMessage();
        }

        @Override
        public List<Object> peekMessage(int cnt) {
            return this.delegate.peekMessage(cnt);
        }

        @Override
        public void peekEachMessage(Consumer<? super Object> consumer) {
            this.delegate.peekEachMessage(consumer);
        }

        @Override
        public void peekEachMessage(int startIndex, Consumer<? super Object> consumer) {
            this.delegate.peekEachMessage(startIndex, consumer);
        }

        @Override
        public void skipMessage(int cnt) {
            releaseSlots(() -> {
                this.delegate.skipMessage(cnt);
                return null;
            });
        }

        @Override
        public void discard() {
            releaseSlots(() -> {
                this.delegate.discard();
                return null;
            });
        }

        @Override
        public void returnToHead() {
            this.delegate.returnToHead();
        }

        @Override
        public void returnToTail() {
            this.delegate.returnToTail();
        }
    }

    private final class SendView implements ProtoSndQueueView<Object> {
        private final ProtoSndQueueView<Object> delegate;

        private SendView(ProtoSndQueueView<Object> delegate) {
            this.delegate = delegate;
        }

        @Override
        public String getKey() {
            return this.delegate.getKey();
        }

        @Override
        public int slotSize() {
            return this.delegate.slotSize();
        }

        @Override
        public boolean offerMessage(Object[] values) {
            synchronized (queue) {
                return this.delegate.offerMessage(values);
            }
        }

        @Override
        public boolean offerMessage(Object value) {
            return this.delegate.offerMessage(value);
        }

        @Override
        public boolean offerMessage(List<Object> values) {
            synchronized (queue) {
                return this.delegate.offerMessage(values);
            }
        }

        @Override
        public boolean offerMessage(ProtoRcvQueue<Object> values) {
            synchronized (queue) {
                return this.delegate.offerMessage(values);
            }
        }

        @Override
        public void discard() {
            boolean wasFull = queue.slotSize() == 0;
            this.delegate.discard();
            fireWritableIfRecovered(wasFull);
        }

        @Override
        public void push() {
            this.delegate.push();
        }
    }
}
