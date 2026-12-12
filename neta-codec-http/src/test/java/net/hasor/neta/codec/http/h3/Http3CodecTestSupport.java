/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.data.ProtoSndQueueView;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.h3.qpack.QpackTestSupport;
import org.junit.jupiter.api.AfterEach;

public abstract class Http3CodecTestSupport {
    public static final String name = "test";

    public static final int poolSize = 8;

    public static final Http3Settings CLIENT_H3_SETTINGS = Http3Settings.defaultLocalSettings(false);

    public static final Http3Settings SERVER_H3_SETTINGS = Http3Settings.defaultLocalSettings(true);

    private NetManager manager;

    public ProtoContext openCodecContext() throws IOException {
        if (this.manager == null) {
            NetConfig config = new NetConfig();
            config.setBufAllocator(ByteBufAllocator.DEFAULT);
            config.setIoThreads(1);
            config.setTaskThreads(1);
            this.manager = new NetManager(config);
        }

        // Use a separate pipeline context for each side of the codec round trip.
        AtomicReference<ProtoContext> captured = new AtomicReference<>();
        this.manager.connectSync(new VrtSocketAddress(1), captured::set, VrtSoConfig.asServer());
        return captured.get();
    }

    @AfterEach
    void closeCodecContexts() throws IOException {
        if (this.manager != null) {
            this.manager.shutdown();
        }
    }

    /** Concatenates all ByteBufs from a queue into a single ByteBuf. */
    public static ByteBuf combineAll(SimpleProtoSndQueue<ByteBuf> queue) {
        int total = 0;
        List<ByteBuf> bufs = new ArrayList<>();

        while (queue.size() > 0) {
            ByteBuf b = queue.poll();
            total += b.readableBytes();
            bufs.add(b);
        }
        ByteBuf combined = ByteBufAllocator.DEFAULT.buffer(total);
        for (ByteBuf b : bufs) {
            int len = b.readableBytes();
            byte[] tmp = new byte[len];
            b.getBytes(0, tmp, 0, len);
            combined.writeBytes(tmp, 0, len);
        }
        combined.markWriter();
        return combined;
    }

    /** 解析 RFC 文档形式的十六进制向量，空白会被忽略。 */
    public static byte[] hex(String text) {
        return QpackTestSupport.hex(text);
    }

    public static byte[] join(byte[]... parts) {
        int total = 0;
        for (byte[] part : parts) {
            total += part.length;
        }
        byte[] result = new byte[total];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }
        return result;
    }

    /** 拼出一个 HTTP/3 frame 的线格式：可变长整数的类型和长度，后面是负载。 */
    public static byte[] frame(long type, byte[] payload) {
        byte[] typeBytes = QuicVarInt.encode(type);
        byte[] lengthBytes = QuicVarInt.encode(payload.length);
        byte[] result = new byte[typeBytes.length + lengthBytes.length + payload.length];
        System.arraycopy(typeBytes, 0, result, 0, typeBytes.length);
        System.arraycopy(lengthBytes, 0, result, typeBytes.length, lengthBytes.length);
        System.arraycopy(payload, 0, result, typeBytes.length + lengthBytes.length, payload.length);
        return result;
    }

    public static byte[] frame(long type, String hexPayload) {
        return frame(type, hex(hexPayload));
    }

    /** 创建一个内容为 {@code bytes} 的可读缓冲区。 */
    public static ByteBuf buf(byte[] bytes) {
        ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(bytes.length);
        buffer.writeBytes(bytes);
        buffer.markWriter();
        return buffer;
    }

    /** 创建一个内容为 {@code bytes} 的可读缓冲区。 */
    public static ByteBuf buf(String hex) {
        return buf(hex(hex));
    }

    /** 把缓冲区的可读内容读成十六进制字符串。 */
    public static String toHex(ByteBuf buffer) {
        byte[] bytes = new byte[buffer.readableBytes()];
        buffer.getBytes(0, bytes, 0, bytes.length);
        StringBuilder builder = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            builder.append(String.format("%02x", b & 0xFF));
        }
        return builder.toString();
    }

    public static String toHex(byte[] bytes) {
        StringBuilder builder = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            builder.append(String.format("%02x", b & 0xFF));
        }
        return builder.toString();
    }

    public static class SimpleProtoRcvQueue<T> implements ProtoRcvQueue<T> {
        private final List<T> list = new ArrayList<>();

        public void add(T item) {
            list.add(item);
        }

        @Override
        public int getCapacity() {
            return Integer.MAX_VALUE;
        }

        @Override
        public int queueSize() {
            return list.size();
        }

        @Override
        public List<T> takeMessage(int cnt) {
            if (list.isEmpty()) {
                return Collections.emptyList();
            }

            int take = cnt < 0 ? list.size() : Math.min(cnt, list.size());
            List<T> result = new ArrayList<>(list.subList(0, take));
            list.subList(0, take).clear();
            return result;
        }

        @Override
        public List<T> peekMessage(int cnt) {
            if (list.isEmpty()) {
                return Collections.emptyList();
            }

            int take = Math.min(cnt, list.size());
            return new ArrayList<>(list.subList(0, take));
        }

        @Override
        public void skipMessage(int cnt) {
            int skip = Math.min(cnt, list.size());
            list.subList(0, skip).clear();
        }

        @Override
        public void drainToQueue(String key, int cnt) {
            throw new UnsupportedOperationException("test receive queue does not support named views.");
        }

        @Override
        public void drainToQueue(String key, int cnt, Predicate<T> predicate) {
            throw new UnsupportedOperationException("test receive queue does not support named views.");
        }

        @Override
        public void discard(String key) {
        }

        @Override
        public List<String> queueNames() {
            return Collections.emptyList();
        }

        @Override
        public boolean hasQueue(String key) {
            return false;
        }

        @Override
        public ProtoRcvQueueView<T> queueView(String key) {
            throw new UnsupportedOperationException("test receive queue does not support named views.");
        }
    }

    public static class SimpleProtoSndQueue<T> implements ProtoSndQueue<T> {
        final List<T> list = new ArrayList<>();

        @Override
        public int getCapacity() {
            return Integer.MAX_VALUE;
        }

        @Override
        public int slotSize() {
            return Integer.MAX_VALUE;
        }

        @Override
        public boolean offerMessage(T[] offerList) {
            Collections.addAll(list, offerList);
            return true;
        }

        @Override
        public boolean offerMessage(List<T> offerList) {
            list.addAll(offerList);
            return true;
        }

        @Override
        public boolean offerMessage(ProtoRcvQueue<T> offerList) {
            while (offerList.hasMore()) {
                list.add(offerList.takeMessage());
            }
            return true;
        }

        public int size() {
            return list.size();
        }

        public T poll() {
            return list.isEmpty() ? null : list.remove(0);
        }

        @Override
        public ProtoSndQueueView<T> subQueue(String key) {
            throw new UnsupportedOperationException("test send queue does not support named views.");
        }

        @Override
        public List<String> subKeys() {
            return Collections.emptyList();
        }

        @Override
        public boolean hasSub(String key) {
            return false;
        }
    }

    /** 只有 {@code capacity} 个槽位的发送队列，用来测试下游没有空位时的背压。 */
    public static class BoundedProtoSndQueue<T> extends SimpleProtoSndQueue<T> {
        private final int capacity;

        public BoundedProtoSndQueue(int capacity) {
            this.capacity = capacity;
        }

        @Override
        public int getCapacity() {
            return this.capacity;
        }

        @Override
        public int slotSize() {
            return Math.max(0, this.capacity - this.list.size());
        }

        @Override
        public boolean offerMessage(T offerMessage) {
            return this.slotSize() > 0 && super.offerMessage(offerMessage);
        }
    }
}
