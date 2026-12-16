/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.quic.QuicStopSendingException;
import net.hasor.neta.channel.transport.quic.QuicStreamResetException;
import net.hasor.neta.codec.http.HttpObject;

/**
 * 不依赖 QUIC 传输的 HTTP/3 回环：两端各有一条 {@link Http3ContextImpl}，stream 管线上的编解码器由测试手工驱动，
 * 一端写出的字节直接喂给对端的接收方向。用来验证连接层的协议规则：control stream、QPACK 指令流、
 * 被阻塞的 stream 被重新唤醒。
 * <pre>
 * Http3Loopback loop = new Http3Loopback(this::openCodecContext, clientSettings, serverSettings).start();
 * Http3Loopback.Stream stream = loop.request();
 * stream.send(HttpObjectUtils.newFullRequest(HTTP_3_0, GET, "/"));
 * List&lt;HttpObject&gt; request = stream.takeRemote();
 * </pre>
 * stream ID 按真实 QUIC 的规则分配：请求 0、4、8……，客户端的单向 stream 2、6、10……，服务端的 3、7、11……。
 */
public final class Http3Loopback {
    /** 每次调用返回一条虚拟通道上的管线上下文。 */
    public interface Contexts {
        ProtoContext open() throws IOException;
    }

    /** control stream。 */
    public static final int CONTROL = Http3ContextImpl.CONTROL_STREAM;
    /** QPACK encoder stream。 */
    public static final int ENCODER = Http3ContextImpl.ENCODER_STREAM;
    /** QPACK decoder stream。 */
    public static final int DECODER = Http3ContextImpl.DECODER_STREAM;

    private static final byte[]   EMPTY    = new byte[0];
    private static final byte[][] PREFIXES = { { 0x00 }, { 0x02 }, { 0x03 } };

    public final Peer client;
    public final Peer server;

    public Http3Loopback(Contexts contexts, Http3Settings clientSettings, Http3Settings serverSettings) throws Exception {
        this.client = new Peer(false, clientSettings, contexts);
        this.server = new Peer(true, serverSettings, contexts);
        this.client.peer = this.server;
        this.server.peer = this.client;
    }

    /** 两端都启动：打开 control stream 和 QPACK stream，发送 SETTINGS。 */
    public Http3Loopback start() {
        this.server.start();
        this.client.start();
        return this;
    }

    /** 客户端发起一条请求 stream。 */
    public Stream request() {
        return this.client.request(this.client.nextRequest());
    }

    /** 服务端打开一条承载推送的 push stream。 */
    public Stream push(long pushId) {
        long streamId = this.server.nextUniStream();
        Sender outbound = this.server.sender(streamId, pushId);
        Receiver remote = this.client.receiver(streamId);
        return new Stream(streamId, outbound, remote, null, null);
    }

    /** 一条 stream 的两端。 */
    public final class Stream {
        public final long     streamId;
        /** 发起方的发送方向。 */
        public final Sender   outbound;
        /** 对端的接收方向。 */
        public final Receiver remote;
        /** 发起方的接收方向，单向 stream 没有这一侧。 */
        public final Receiver inbound;
        /** 对端的发送方向，单向 stream 没有这一侧。 */
        public final Sender   peerOutbound;

        Stream(long streamId, Sender outbound, Receiver remote, Receiver inbound, Sender peerOutbound) {
            this.streamId = streamId;
            this.outbound = outbound;
            this.remote = remote;
            this.inbound = inbound;
            this.peerOutbound = peerOutbound;
        }

        /** 发起方写出消息，返回 {@code false} 表示编码器什么都没有发出。 */
        public boolean send(HttpObject... messages) {
            return this.outbound.send(this.remote, messages);
        }

        /** 对端写出消息。 */
        public boolean reply(HttpObject... messages) {
            return this.peerOutbound.send(this.inbound, messages);
        }

        /** 取走对端应用收到的对象。 */
        public List<HttpObject> takeRemote() {
            return this.remote.take();
        }

        /** 取走发起方应用收到的对象。 */
        public List<HttpObject> takeInbound() {
            return this.inbound.take();
        }
    }

    // ========================= 一端 =========================

    /** 一端：连接状态加上所有 stream 的管线。 */
    public final class Peer {
        public final boolean       serverMode;
        public final Http3Settings settings;
        public final Http3Context  connection;
        public       Peer          peer;

        private final Contexts            contexts;
        private final Map<Long, Receiver> inbound     = new HashMap<>();
        /** 被扣住的 QPACK encoder stream 数据，{@link #releaseEncoderInstructions()} 放行。 */
        private final List<byte[]>        held        = new ArrayList<>();
        private       boolean             holdEncoder;
        /** 连接层 Transport.close 收到的应用层错误码，没有关闭过时为 -1。 */
        public        long                closedWith  = -1;
        public        String              closeReason;
        private       long                nextRequest = 0;
        private       long                nextFreeUni;

        private Peer(boolean serverMode, Http3Settings settings, Contexts contexts) {
            this.serverMode = serverMode;
            this.settings = settings;
            this.contexts = contexts;
            this.nextFreeUni = serverMode ? 15 : 14;
            this.connection = new Http3ContextImpl(serverMode, settings, new Http3ContextImpl.Transport() {
                @Override
                public void open(int streamKind) {
                    deliver(streamKind, PREFIXES[streamKind]);
                }

                @Override
                public void write(int streamKind, byte[] data) {
                    deliver(streamKind, data);
                }

                @Override
                public void close(long errorCode, String reason) {
                    Peer.this.closedWith = errorCode;
                    Peer.this.closeReason = reason;
                }
            });
        }

        private void start() {
            ((Http3ContextImpl) this.connection).start();
        }

        private void deliver(int streamKind, byte[] data) {
            if (streamKind == ENCODER && this.holdEncoder) {
                this.held.add(data);
                return;
            }
            this.peer.receiver(uniStreamId(streamKind)).feed(data, false);
        }

        /** 本端某种单向 stream 的 stream ID。 */
        public long uniStreamId(int streamKind) {
            return (this.serverMode ? 3 : 2) + 4L * streamKind;
        }

        /** 分配一个新的单向 stream ID，不与连接层的 control stream 和 QPACK stream 冲突。 */
        public long nextUniStream() {
            long streamId = this.nextFreeUni;
            this.nextFreeUni += 4;
            return streamId;
        }

        public long nextRequest() {
            long streamId = this.nextRequest;
            this.nextRequest += 4;
            return streamId;
        }

        /** 对端在本端的接收方向上打开一条 stream。 */
        public Receiver receiver(long streamId) {
            return this.inbound.computeIfAbsent(streamId, id -> {
                try {
                    return new Receiver(Peer.this, id);
                } catch (Exception e) {
                    throw new IllegalStateException("cannot open the pipeline of stream " + id, e);
                }
            });
        }

        /** 本端在一条 stream 上的发送方向。 */
        public Sender sender(long streamId, long pushId) {
            try {
                return new Sender(Peer.this, streamId, pushId);
            } catch (Exception e) {
                throw new IllegalStateException("cannot open the pipeline of stream " + streamId, e);
            }
        }

        public Stream request(long streamId) {
            Sender outbound = this.sender(streamId, -1);
            Receiver remote = this.peer.receiver(streamId);
            Receiver inbound = this.receiver(streamId);
            Sender peerOutbound = this.peer.sender(streamId, -1);
            inbound.peer = remote;
            remote.peer = inbound;
            return new Stream(streamId, outbound, remote, inbound, peerOutbound);
        }

        /** 扣住本端 QPACK encoder stream 上写出的指令：对端的字段区段将保持阻塞。 */
        public void holdEncoderInstructions() {
            this.holdEncoder = true;
        }

        /** 放行被扣住的 QPACK encoder stream 指令，对端被阻塞的 stream 随后重新解码。 */
        public void releaseEncoderInstructions() {
            this.holdEncoder = false;
            List<byte[]> pending = new ArrayList<>(this.held);
            this.held.clear();
            for (byte[] data : pending) {
                deliver(ENCODER, data);
            }
        }

        /** 向对端的一条单向 stream 上写入一段数据。 */
        public void send(int streamKind, byte[] data) {
            this.peer.receiver(this.uniStreamId(streamKind)).feed(data, false);
        }

        /** 结束本端的一条单向 stream。 */
        public void finish(int streamKind) {
            this.peer.receiver(this.uniStreamId(streamKind)).feed(EMPTY, true);
        }

        /** 取走本端 control stream 的接收管线收到的事件，例如对端的 GOAWAY。 */
        public List<Object> remoteEvents() {
            return this.receiver(this.peer.uniStreamId(CONTROL)).events();
        }

        @Override
        public String toString() {
            return this.serverMode ? "server" : "client";
        }
    }

    // ========================= 管线 =========================

    /** 管线抛出的、{@code onError} 没有处理的异常：框架会把它交给应用。 */
    public static final class Unhandled extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        Unhandled(Throwable cause) {
            super(cause);
        }
    }

    /** 把异常交给管线的 {@code onError}，相当于框架对下一条 handler 的处理。 */
    private static final class Holder implements ProtoExceptionHolder {
        public boolean cleared;

        @Override
        public void clear() {
            this.cleared = true;
        }
    }

    /** 没有下游 handler 的管线使用的队列。 */
    private static <T> ProtoQueue<T> sink() {
        return new ProtoQueue<>(16);
    }

    public static final class RecordingContext implements ProtoContext {
        private final ProtoContext     delegate;
        /** 管线在消息回调之外交给发送路径的 frame：PUSH_PROMISE、431 响应。 */
        final         List<Http3Frame> encoded = new ArrayList<>();
        final         List<Object>     events  = new ArrayList<>();

        RecordingContext(ProtoContext delegate) {
            this.delegate = delegate;
        }

        @Override
        public NetConfig getConfig() {
            return this.delegate.getConfig();
        }

        @Override
        public SoChannel<?> getChannel() {
            return this.delegate.getChannel();
        }

        @Override
        public SoContext getSoContext() {
            return this.delegate.getSoContext();
        }

        @Override
        public String getStackName() {
            return this.delegate.getStackName();
        }

        @Override
        public <T> T context(Class<T> attachment) {
            return this.delegate.context(attachment);
        }

        @Override
        public <T> T context(Class<T> attachmentType, T attachment) {
            return this.delegate.context(attachmentType, attachment);
        }

        @Override
        public <T> T rootContext(Class<T> type) {
            return this.delegate.rootContext(type);
        }

        @Override
        public <T> T rootContext(Class<T> type, T value) {
            return this.delegate.rootContext(type, value);
        }

        @Override
        public <T> T flash(String key) {
            return this.delegate.flash(key);
        }

        @Override
        public <T> T flash(String key, T flash) {
            return this.delegate.flash(key, flash);
        }

        @Override
        public Future<?> sendData(Object writeData) {
            throw new UnsupportedOperationException("sendData");
        }

        @Override
        public Future<?> sendEncoded(Object encodedData) {
            this.encoded.add((Http3Frame) encodedData);
            return null;
        }

        @Override
        public Future<?> sendEncoded(Object[] encodedData) {
            for (Object encoded : encodedData) {
                this.encoded.add((Http3Frame) encoded);
            }
            return null;
        }

        @Override
        public <T> void fireEvent(Class<T> eventType, T event) {
            this.events.add(event);
        }

        @Override
        public <T> void fireEventReverse(Class<T> eventType, T event) {
            this.events.add(event);
        }

        @Override
        public <T> void fireEventRcv(Class<T> eventType, T event) {
            this.events.add(event);
        }

        @Override
        public <T> void fireEventSnd(Class<T> eventType, T event) {
            this.events.add(event);
        }

        @Override
        public Timeout schedule(Runnable task, long delay, TimeUnit unit) {
            return this.delegate.schedule(task, delay, unit);
        }

        @Override
        public Future<?> flush() {
            return null;
        }

        @Override
        public ByteBufAllocator byteBufAllocator() {
            return this.delegate.byteBufAllocator();
        }

        @Override
        public boolean isRcv() {
            return this.delegate.isRcv();
        }

        @Override
        public boolean isSnd() {
            return this.delegate.isSnd();
        }
    }

    /** 取走队列里的全部缓冲区并拼接成字节数组。 */
    private static byte[] drain(ProtoQueue<ByteBuf> out) {
        List<ByteBuf> buffers = out.takeMessage(-1);
        int total = 0;
        for (ByteBuf buffer : buffers) {
            total += buffer.readableBytes();
        }
        byte[] data = new byte[total];
        int offset = 0;
        for (ByteBuf buffer : buffers) {
            int length = buffer.readableBytes();
            buffer.getBytes(0, data, offset, length);
            offset += length;
            buffer.release();
        }
        return data;
    }

    /** 在一条管线上处理异常：交给语义层的 {@code onError}，它没有接住的异常记录为 {@link Unhandled}。 */
    private static void fail(Http3ObjectDuplex objects, ProtoContext context, boolean isRcv, Throwable e) {
        System.out.println("[dbg-fail] rcv=" + isRcv + " " + e);
        Holder holder = new Holder();
        try {
            objects.onError(context, isRcv, e, holder);
        } catch (Throwable inner) {
            throw new Unhandled(inner);
        }
        if (!holder.cleared) {
            throw new Unhandled(e);
        }
    }

    /** 一条 stream 的接收方向：frame 解码器加语义解码器。 */
    public final class Receiver {
        public final long              streamId;
        public final ProtoContext      context;
        public final RecordingContext  recording;
        public final Http3FrameDuplex  frames;
        public final Http3ObjectDuplex objects;

        private final ProtoQueue<ByteBuf>    bytes    = new ProtoQueue<>(16);
        /** frame 解码器的输出，语义解码器的输入。 */
        final         ProtoQueue<Http3Frame> bridge   = new ProtoQueue<>(16);
        /** 应用收到的对象。 */
        final         ProtoQueue<HttpObject> app      = new ProtoQueue<>(16);
        private final ProtoQueue<Http3Frame> replyIn  = new ProtoQueue<>(16);
        private final ProtoQueue<ByteBuf>    replyOut = new ProtoQueue<>(16);
        /** 同一条 stream 上对端的接收方向，协议响应（例如 431）发给它。 */
        private       Receiver               peer;
        /** 对端写来的每一段数据，按到达顺序。 */
        public final  List<byte[]>           wire     = new ArrayList<>();

        private Receiver(Peer owner, long streamId) throws Exception {
            this.streamId = streamId;
            this.recording = new RecordingContext(owner.contexts.open());
            this.context = this.recording;
            this.context.context(Http3Context.class, owner.connection);
            this.frames = new Http3FrameDuplex(owner.serverMode, owner.settings);
            this.objects = new Http3ObjectDuplex(owner.serverMode, owner.settings);
            try {
                this.frames.onInit("h3-frame", 16, 16, this.context);
                this.objects.onInit("h3-object", 16, 16, this.context);
            } catch (Throwable e) {
                throw new IllegalStateException("cannot initialize the receiving pipeline", e);
            }
        }

        /** 对端写来一段数据；{@code fin} 表示 stream 在这段数据之后结束。 */
        public void feed(byte[] data, boolean fin) {
            if (Boolean.parseBoolean(System.getProperty("h3.feed", "false"))) {
                System.out.println("[dbg-feed] stream=" + this.streamId + " fin=" + fin + " bytes=" + data.length + " hex=" + Http3CodecTestSupport.toHex(data));
            }
            this.wire.add(data);
            this.bytes.offerMessage(Http3CodecTestSupport.buf(data));
            this.frames.pushFallbackMeta(this.streamId, fin);
            try {
                this.frames.onMessage(this.context, true, this.bytes, this.bridge, sink(), sink());
            } catch (Throwable e) {
                fail(this.objects, this.context, true, e);
            }
            this.decode();
        }

        /** 重新驱动语义解码器：被 QPACK 阻塞的 frame 在指令到达后重试。 */
        public void process() {
            this.decode();
        }

        private void decode() {
            try {
                this.objects.onMessage(this.context, true, this.bridge, this.app, sink(), sink());
            } catch (Throwable e) {
                fail(this.objects, this.context, true, e);
            }
            this.reply();
        }

        /** 模拟对端复位这条 stream。 */
        public void reset(long errorCode) {
            fail(this.objects, this.context, true, new QuicStreamResetException(errorCode, this.streamId, 0));
        }

        /** 模拟输入关闭事件：对端结束或者本端停止读取之后，框架重新驱动管线。 */
        public void closeInput(boolean local) {
            SoEvent event = SoEventObject.of(this.context.getChannel(), SoInputCloseEvent.class, new SoInputCloseEvent(local));
            try {
                this.frames.onEvent(this.context, event, true);
                this.objects.onEvent(this.context, event, true);
            } catch (Throwable e) {
                throw new Unhandled(e);
            }
            try {
                this.frames.onMessage(this.context, true, this.bytes, this.bridge, sink(), sink());
            } catch (Throwable e) {
                fail(this.objects, this.context, true, e);
            }
            this.decode();
        }

        /** 管线自己产生的 frame（例如 431 响应）经发送方向送给对端。 */
        private void reply() {
            if (this.recording.encoded.isEmpty()) {
                return;
            }
            while (!this.recording.encoded.isEmpty()) {
                this.replyIn.offerMessage(this.recording.encoded.remove(0));
            }
            try {
                this.frames.onMessage(this.context, false, sink(), sink(), this.replyIn, this.replyOut);
            } catch (Throwable e) {
                throw new Unhandled(e);
            }
            byte[] data = drain(this.replyOut);
            if (this.peer != null && data.length > 0) {
                this.peer.feed(data, false);
            }
        }

        /** 取走应用收到的对象。 */
        public List<HttpObject> take() {
            return this.app.takeMessage(-1);
        }

        /** 取走这条管线发给应用的事件。 */
        public List<Object> events() {
            List<Object> events = new ArrayList<>(this.recording.events);
            this.recording.events.clear();
            return events;
        }

        /** 还在等待 QPACK 动态表条目的 frame。 */
        public List<Http3Frame> pendingFrames() {
            return this.bridge.peekMessage(-1);
        }
    }

    /** 一条 stream 的发送方向：语义编码器加 frame 编码器。 */
    public final class Sender {
        public final long              streamId;
        public final ProtoContext      context;
        public final Http3ObjectDuplex objects;
        public final Http3FrameDuplex  frames;

        /** 语义编码器的输出，frame 编码器的输入。 */
        final         ProtoQueue<Http3Frame> bridge = new ProtoQueue<>(16);
        private final ProtoQueue<HttpObject> in     = new ProtoQueue<>(16);
        private final ProtoQueue<ByteBuf>    out    = new ProtoQueue<>(16);

        private Sender(Peer owner, long streamId, long pushId) throws Exception {
            this.streamId = streamId;
            this.context = new RecordingContext(owner.contexts.open());
            this.context.context(Http3Context.class, owner.connection);
            this.objects = new Http3ObjectDuplex(owner.serverMode, owner.settings);
            this.objects.useStreamId(streamId);
            if (pushId >= 0) {
                this.objects.pushStream(pushId);
            }
            this.frames = new Http3FrameDuplex(owner.serverMode, owner.settings);
            try {
                this.objects.onInit("h3-object", 16, 16, this.context);
                this.frames.onInit("h3-frame", 16, 16, this.context);
            } catch (Throwable e) {
                throw new IllegalStateException("cannot initialize the sending pipeline", e);
            }
        }

        /** 写出消息，返回 {@code false} 表示编码器什么都没有发出。 */
        public boolean send(Receiver target, HttpObject... messages) {
            for (HttpObject message : messages) {
                this.in.offerMessage(message);
            }
            try {
                this.objects.onMessage(this.context, false, sink(), sink(), this.in, this.bridge);
                this.takeEventFrames();
            } catch (Throwable e) {
                fail(this.objects, this.context, false, e);
                this.in.clearAndRelease();
                return false;
            }
            return this.transmit(target);
        }

        /** 服务端：在请求 stream 上发出 PUSH_PROMISE。事件的 Push ID 为负数时由连接层分配。 */
        public void promise(Http3PushPromiseEvent event) {
            try {
                this.objects.onEvent(this.context, SoEventObject.of(this.context.getChannel(), Http3PushPromiseEvent.class, event), false);
                this.takeEventFrames();
            } catch (Throwable e) {
                fail(this.objects, this.context, false, e);
            }
        }

        /** 应用取消这条 stream。 */
        public void cancel(Http3ResetEvent event) {
            try {
                this.objects.onEvent(this.context, SoEventObject.of(this.context.getChannel(), Http3ResetEvent.class, event), false);
            } catch (Throwable e) {
                throw new Unhandled(e);
            }
        }

        /** 模拟对端要求本端停止发送。 */
        public void stopSending(long errorCode) {
            fail(this.objects, this.context, false, new QuicStopSendingException(errorCode, this.streamId));
        }

        /** 把已经编码好的 frame 写到对端。 */
        public boolean transmit(Receiver target) {
            boolean fin = false;
            for (Http3Frame frame : this.bridge.peekMessage(-1)) {
                fin |= frame.fin() || frame.type() == Http3Frame.END_OF_STREAM;
            }
            try {
                this.frames.onMessage(this.context, false, sink(), sink(), this.bridge, this.out);
            } catch (Throwable e) {
                throw new Unhandled(e);
            }
            byte[] data = drain(this.out);
            if (data.length > 0) {
                target.feed(data, fin);
            }
            return data.length > 0;
        }

        /** 取出发送方向上发给应用的事件，例如请求被拒绝。 */
        public List<Object> events() {
            RecordingContext recording = (RecordingContext) this.context;
            List<Object> events = new ArrayList<>(recording.events);
            recording.events.clear();
            return events;
        }

        /** 还没有经过 frame 编码器发出的 frame。 */
        public List<Http3Frame> pendingFrames() {
            return this.bridge.peekMessage(-1);
        }

        private void takeEventFrames() {
            RecordingContext recording = (RecordingContext) this.context;
            for (Http3Frame frame : recording.encoded) {
                this.bridge.offerMessage(frame);
            }
            recording.encoded.clear();
        }
    }
}
