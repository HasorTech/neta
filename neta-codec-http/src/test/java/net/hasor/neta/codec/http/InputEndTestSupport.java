package net.hasor.neta.codec.http;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Drives scoped input-close events for codecs invoked without a pipeline. */
public final class InputEndTestSupport {
    private final Map<Object, Notification> notified = new IdentityHashMap<>();

    public <I, O> ProtoStatus processMessages(ProtoHandler<I, O> handler, ProtoContext context, ProtoRcvQueue<I> src, ProtoSndQueue<O> dst) throws Throwable {
        Notification notification = this.notified.computeIfAbsent(handler, ignored -> new Notification(context));
        return handler.onMessage(notification.context, src, dst);
    }

    public <RI, RO, SI, SO> ProtoStatus processMessages(ProtoDuplex<RI, RO, SI, SO> handler, ProtoContext context, ProtoRcvQueue<RI> rcvUp, ProtoSndQueue<RO> rcvDown, ProtoRcvQueue<SI> sndUp, ProtoSndQueue<SO> sndDown) throws Throwable {
        Notification notification = this.notified.computeIfAbsent(handler, ignored -> new Notification(context));
        return handler.onMessage(notification.context, true, rcvUp, rcvDown, sndUp, sndDown);
    }

    public boolean isComplete(Object handler) {
        Notification notification = this.notified.get(handler);
        return notification != null && notification.completion.isDone() && !notification.completion.isCompletedExceptionally();
    }

    public <I, O> ProtoStatus process(ProtoHandler<I, O> handler, ProtoContext context, ProtoRcvQueue<I> src, ProtoSndQueue<O> dst) throws Throwable {
        Notification notification = this.notified.get(handler);
        if (notification == null) {
            notification = new Notification(context);
            this.notified.put(handler, notification);
            handler.onEvent(notification.context, notification.event);
        }
        return handler.onMessage(notification.context, src, dst);
    }

    public <RI, RO, SI, SO> ProtoStatus process(ProtoDuplex<RI, RO, SI, SO> handler, ProtoContext context, ProtoRcvQueue<RI> rcvUp, ProtoSndQueue<RO> rcvDown, ProtoRcvQueue<SI> sndUp, ProtoSndQueue<SO> sndDown) throws Throwable {
        Notification notification = this.notified.get(handler);
        if (notification == null) {
            notification = new Notification(context);
            this.notified.put(handler, notification);
            handler.onEvent(notification.context, notification.event, true);
        }
        return handler.onMessage(notification.context, true, rcvUp, rcvDown, sndUp, sndDown);
    }

    private static final class Notification {
        private final CompletableFuture<Void> completion;
        private final ProtoContext            context;
        private final SoEvent                 event;

        private Notification(ProtoContext delegate) {
            SoInputCloseEvent input = new SoInputCloseEvent();
            this.completion = input.defer();
            this.context = new InputEndContext(delegate, this.completion);
            this.event = SoEventObject.of(delegate == null ? null : delegate.getChannel(), SoInputCloseEvent.class, input);
        }
    }

    private static final class InputEndContext implements ProtoContext {
        private final ProtoContext delegate;
        private final CompletableFuture<Void> completion;

        private InputEndContext(ProtoContext delegate, CompletableFuture<Void> completion) {
            this.delegate = delegate;
            this.completion = completion;
        }

        @Override
            public NetConfig getConfig() {
                return this.delegate == null ? null : this.delegate.getConfig();
            }

            @Override
            public SoChannel<?> getChannel() {
                return this.delegate == null ? null : this.delegate.getChannel();
            }

            @Override
            public SoContext getSoContext() {
                return this.delegate == null ? null : this.delegate.getSoContext();
            }

            @Override
            public String getStackName() {
                return this.delegate == null ? null : this.delegate.getStackName();
            }

            @Override
            public <T> T context(Class<T> type) {
                return this.delegate == null ? null : this.delegate.context(type);
            }

            @Override
            public <T> T context(Class<T> type, T value) {
                return this.delegate == null ? null : this.delegate.context(type, value);
            }

            @Override
            public <T> T rootContext(Class<T> type) {
                return this.delegate == null ? null : this.delegate.rootContext(type);
            }

            @Override
            public <T> T rootContext(Class<T> type, T value) {
                return this.delegate == null ? null : this.delegate.rootContext(type, value);
            }

            @Override
            public <T> T flash(String key) {
                return this.delegate == null ? null : this.delegate.flash(key);
            }

            @Override
            public <T> T flash(String key, T value) {
                return this.delegate == null ? null : this.delegate.flash(key, value);
            }

            @Override
            public Future<?> sendData(Object data) {
                return this.delegate == null ? null : this.delegate.sendData(data);
            }

            @Override
            public Future<?> sendEncoded(Object data) {
                return this.delegate == null ? null : this.delegate.sendEncoded(data);
            }

            @Override
            public Future<?> sendEncoded(Object[] data) {
                return this.delegate == null ? null : this.delegate.sendEncoded(data);
            }

            @Override
            public Future<?> flush() {
                return this.delegate == null ? null : this.delegate.flush();
            }

            @Override
            public ByteBufAllocator byteBufAllocator() {
                return this.delegate == null ? null : this.delegate.byteBufAllocator();
            }

            @Override
            public <T> void fireEvent(Class<T> type, T event) throws Throwable {
                if (this.delegate != null) {
                    this.delegate.fireEvent(type, event);
                }
            }

            @Override
            public <T> void fireEventReverse(Class<T> type, T event) throws Throwable {
                if (this.delegate != null) {
                    this.delegate.fireEventReverse(type, event);
                }
            }

            @Override
            public <T> void fireEventRcv(Class<T> type, T event) throws Throwable {
                if (event instanceof SoInputCloseEvent) {
                    this.completion.complete(null);
                    return;
                }
                if (this.delegate != null) {
                    this.delegate.fireEventRcv(type, event);
                }
            }

            @Override
            public <T> void fireEventSnd(Class<T> type, T event) throws Throwable {
                if (this.delegate != null) {
                    this.delegate.fireEventSnd(type, event);
                }
            }

            @Override
            public boolean isRcv() {
                return this.delegate == null || this.delegate.isRcv();
            }

            @Override
            public boolean isSnd() {
                return this.delegate != null && this.delegate.isSnd();
            }

        public ProtoContext getDelegate() {
            return this.delegate;
        }

        public CompletableFuture<Void> getCompletion() {
            return this.completion;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof InputEndContext other
                && java.util.Objects.equals(this.delegate, other.delegate)
                && java.util.Objects.equals(this.completion, other.completion);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.delegate);
            hash = 31 * hash + java.util.Objects.hashCode(this.completion);
            return hash;
        }

        @Override
        public String toString() {
            return "InputEndContext[delegate=" + this.delegate + ", completion=" + this.completion + "]";
        }
    }
}
