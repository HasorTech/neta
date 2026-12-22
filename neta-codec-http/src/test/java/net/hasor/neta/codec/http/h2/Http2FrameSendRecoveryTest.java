/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "duplex={0}, slots={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2FrameSendRecoveryTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, 1 }, new Object[] { false, 2 }, new Object[] { true, 1 }, new Object[] { true, 2 });
    }

    private final boolean duplex;
    private final int     slots;

    public Http2FrameSendRecoveryTest(boolean duplex, int slots) {
        this.duplex = duplex;
        this.slots = slots;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullOutputStillVisitsItsConsumerAndDrainsInOrder() throws Exception {
        NetManager manager = new NetManager();
        AtomicBoolean writable = new AtomicBoolean();
        List<byte[]> output = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();

        try {
            ProtoConfig limits = new ProtoConfig();
            limits.setSndSlotSize(this.slots);
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("transport-gate", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        if (writable.get()) {
                            while (src.hasMore() && dst.hasSlot())
                                assertTrue(dst.offerMessage(src.takeMessage()));
                        }
                        return ProtoStatus.Next;
                    }
                });
                if (this.duplex) {
                    ctx.addLast("frames", limits, new Http2FrameDuplex(true));
                } else {
                    ctx.addLastEncoder("frames", limits, new Http2FrameEncoder());
                }
            }, VrtSoConfig.asServer());
            channel.subscribe(p -> p.isSuccess() && p.isOutbound(), p -> output.add(((ByteBuf) p.getData()).asByteArray()));
            channel.subscribe(p -> !p.isSuccess(), p -> failures.add(p.getError()));
            Http2Frame[] first = new Http2Frame[this.slots];
            for (int i = 0; i < first.length; i++)
                first[i] = ping(i);
            channel.sendData(first).get(3, TimeUnit.SECONDS);
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertTrue(output.isEmpty(), "the lower queue must initially retain the encoded frames");

            // No explicit flush/resume: the next send must visit the now-writable consumer.
            writable.set(true);
            channel.sendData(ping(this.slots)).get(3, TimeUnit.SECONDS);

            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertTrue(failures.isEmpty(), failures.toString());
            assertEquals(this.slots + 1, output.size(), "full frame output stopped the downstream consumer");
            for (int i = 0; i < output.size(); i++) {
                byte[] expected = new byte[17];
                expected[2] = 8;
                expected[3] = Http2FrameType.PING;
                expected[16] = (byte) i;
                assertArrayEquals(expected, output.get(i), "wire frame " + i);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static Http2Frame ping(int value) {
        byte[] data = new byte[8];
        data[7] = (byte) value;
        return Http2Frame.ping(0, data);
    }
}
