/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.transport.tcp.TcpChannel;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.ssl.SslContext;
import static org.junit.jupiter.api.Assertions.*;

/** Tracks raw transport storage at the allocator shared by the TCP and TLS handlers. */
final class TransportBufferProbe extends BasicByteBufAllocator {
    private final List<ByteBuffer> buffers         = new CopyOnWriteArrayList<>();
    private final BufferPoolMXBean mappedPool      = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream().filter(pool -> StringUtils.equals("mapped", pool.getName())).findFirst().orElseThrow();
    private final long             initialCapacity = this.mappedPool.getTotalCapacity();
    private       NetChannel       channel;
    private       int              readyAllocations;
    private       long             readyCapacity;

    TransportBufferProbe() {
        super(false, 4096, 4096);
    }

    @Override
    public boolean isDirect() {
        // Ordinary codec ByteBufs use heap storage. The mappings observe only raw transport buffers.
        return false;
    }

    @Override
    public ByteBuffer jvmBuffer(int capacity) {
        ByteBuffer buffer = mapTransportBuffer(capacity);
        this.buffers.add(buffer);
        return buffer;
    }

    static ByteBuffer mapTransportBuffer(int capacity) {
        // TCP and JSSE accept mapped direct buffers. Their JVM pool excludes peer/JDK temporary direct buffers.
        try {
            Path path = Files.createTempFile("neta-transport-test-", ".map");
            try (FileChannel file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.DELETE_ON_CLOSE)) {
                file.position(capacity - 1L);
                file.write(ByteBuffer.allocate(1));
                return file.map(FileChannel.MapMode.READ_WRITE, 0, capacity);
            } finally {
                Files.deleteIfExists(path);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void assertReady(NetChannel channel, String transport) {
        this.channel = assertInstanceOf(TcpChannel.class, channel);
        TcpSoConfig config = (TcpSoConfig) channel.getConfig();
        List<Integer> tls = new ArrayList<>(capacities());
        assertTrue(tls.remove(Integer.valueOf(config.getSwapRcvBuf())), "missing configured TCP receive swap");
        assertTrue(tls.remove(Integer.valueOf(config.getSwapSndBuf())), "missing configured TCP send swap");
        if (StringUtils.equals("TCP", transport)) {
            assertNull(channel.findProtoContext(SslContext.class));
            assertTrue(tls.isEmpty());
        } else {
            SslContext context = channel.findProtoContextByPath(SslContext.class, "tls-detect", "tls");
            assertNotNull(context);
            assertTrue(context.isReady());
            assertEquals(transport, context.getProtocol());
            // A handshake may grow staging storage before the first request is handled.
            assertTrue(tls.size() >= 4);
            assertTrue(tls.stream().allMatch(capacity -> capacity > 0));
        }

        long transportMinimum = (long) config.getSwapRcvBuf() + config.getSwapSndBuf() + tls.stream().sorted().limit(4).mapToLong(Integer::longValue).sum();
        long capacity = capacityDelta();
        assertTrue(capacity >= transportMinimum, "expected at least " + transportMinimum + " mapped bytes at connection readiness, observed " + capacity);
        this.readyAllocations = this.buffers.size();
        this.readyCapacity = capacity;
        report("ready", capacity);
    }

    void assertStable(String phase) {
        assertFalse(this.channel.isClose(), "live storage observation followed channel closure");
        assertEquals(this.readyAllocations, this.buffers.size(), "transport storage grew with retained output at " + phase);
        long capacity = capacityDelta();
        assertEquals(this.readyCapacity, capacity, "live transport storage changed at " + phase);
        report(phase, capacity);
    }

    void assertDetached() throws InterruptedException {
        assertTrue(this.channel.isClose(), "terminal observation preceded channel closure");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        long capacity = capacityDelta();
        // A native completion may outlive protocol closure. Never wait under the channel monitor.
        while ((capacity != 0 || this.metric().totalActiveAllocations() != 0) && System.nanoTime() < deadline) {
            Thread.sleep(5);
            capacity = capacityDelta();
        }

        try {
            report("closed", capacity);
            assertEquals(0, capacity, "closed transport still owns mapped storage");
            assertEquals(0, this.metric().totalActiveAllocations(), "closed transport still owns pipeline buffers");
        } finally {
            // While wrappers are retained, a capacity drop requires explicit cleanup of the mappings.
            Reference.reachabilityFence(this.buffers);
        }
    }

    private List<Integer> capacities() {
        return this.buffers.stream().map(ByteBuffer::capacity).toList();
    }

    private long capacityDelta() {
        return this.mappedPool.getTotalCapacity() - this.initialCapacity;
    }

    private void report(String phase, long capacity) {
        System.out.println("TRANSPORT_STORAGE phase=" + phase + " channel=" + this.channel.getChannelId() + " capacities=" + capacities() + " mappedDelta=" + capacity);
    }
}
