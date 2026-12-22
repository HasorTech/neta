/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "kind={0},encoded={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class NetChannelSendSizeTest {
    private static final String[] BUFFER_KINDS = { "buffer", "array", "nio" };

    public static Collection<Object[]> modes() {
        List<Object[]> modes = new ArrayList<>();
        for (String kind : new String[] { "buffer", "array", "nio", "mixed" }) {
            for (boolean encoded : new boolean[] { false, true })
                modes.add(new Object[] { kind, encoded });
        }

        return modes;
    }

    private final String  kind;
    private final boolean encoded;

    public NetChannelSendSizeTest(String kind, boolean encoded) {
        this.kind = kind;
        this.encoded = encoded;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largeBatchKeepsLongSizeAndReleasesEachOwnedReference() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(1);
        config.setTaskThreads(2);
        NetManager manager = new NetManager(config);
        // Repeated views cross the 2 GiB boundary while sharing a single backing array.
        byte[] shared = new byte[1024 * 1024];

        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> {
            }, TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                for (int count : new int[] { 2047, 2048, 2049, 4097 }) {
                    Object[] parts = new Object[count];
                    List<ByteBuf> observed = new ArrayList<>();
                    long expected = 0;

                    for (int i = 0; i < count; i++) {
                        String type = StringUtils.equals(this.kind, "mixed") ? BUFFER_KINDS[i % BUFFER_KINDS.length] : this.kind;
                        if (StringUtils.equals(type, "array")) {
                            parts[i] = shared;
                            expected += shared.length;
                        } else if (StringUtils.equals(type, "nio")) {
                            ByteBuffer nio = ByteBuffer.wrap(shared);
                            nio.position(7);
                            nio.limit(shared.length - 9);
                            parts[i] = nio;
                            expected += nio.remaining();
                        } else {
                            ByteBuf buffer = ByteBuf.wrap(shared);
                            buffer.retain();
                            observed.add(buffer);
                            parts[i] = buffer;
                            expected += buffer.readableBytes();
                        }
                    }
                    long batchSize = expected;
                    RuntimeException cancelled = new RuntimeException("discard unsent size probe");
                    try {
                        // Nested sends queue under this lock; no transport write occurs until it is released.
                        WriteRetryTestHelper.onWorker(channel, () -> {
                            synchronized (channel) {
                                try {
                                    Future<?> result = this.encoded ? channel.sendEncoded(parts) : channel.sendData(parts);
                                    assertFalse(result.isDone());
                                    SoSndData queued = channel.wContext.peekData();
                                    assertNotNull(queued);
                                    assertEquals(batchSize, queued.getDataSize(), "batch size for " + count + " parts");
                                    assertEquals(batchSize, channel.getPendingSendBytes());
                                    Future<?> writable = channel.whenWritable();
                                    assertTrue(channel.isWritable());
                                    assertEquals(channel.isWritable(), writable.isDone());
                                    assertEquals(7, queued.transferTo(ByteBuffer.allocate(7)));
                                    assertEquals(batchSize, queued.getDataSize(), "original size must survive partial consumption");
                                    assertEquals(batchSize, channel.getPendingSendBytes());
                                    channel.wContext.purge(cancelled);

                                    assertTrue(result.isDone());
                                    assertSame(cancelled, result.getCause());
                                    assertFalse(queued.hasReadable());
                                    assertFalse(channel.wContext.hasPendingData());
                                    assertEquals(0, channel.getPendingSendBytes());
                                    assertTrue(writable.isDone());
                                    assertNull(writable.getCause());
                                    assertSame(channel, writable.getResult());
                                    for (ByteBuf source : observed)
                                        assertEquals(1, source.refCnt());
                                } finally {
                                    channel.wContext.purge(cancelled);
                                }
                            }
                            return null;
                        });
                    } finally {
                        for (ByteBuf source : observed)
                            source.release();
                    }

                    byte[] marker = { 1, 2, 3, 4 };
                    channel.sendData(marker).get(3, TimeUnit.SECONDS);
                    assertArrayEquals(marker, peer.getInputStream().readNBytes(marker.length));
                    // The write Future can complete before the transport retires its byte count.
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (channel.getPendingSendBytes() != 0 && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals(0, channel.getPendingSendBytes());
                }
                channel.close().get(3, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }
}
