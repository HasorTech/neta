/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "topology={0}, entry={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class NetChannelEncoderCloseTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String topology : new String[] { "root", "route", "partition", "nested" }) {
            for (String entry : new String[] { "data", "encoded", "flush" }) {
                cases.add(new Object[] { topology, entry });
            }
        }

        return cases;
    }

    private final String topology;
    private final String entry;

    public NetChannelEncoderCloseTest(String topology, String entry) {
        this.topology = topology;
        this.entry = entry;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void encoderClosePreservesAdmittedOutputButRejectsANewSend() throws Throwable {
        NetManager manager = new NetManager();
        Reply reply = new Reply();
        List<String> wire = new ArrayList<>();
        ProtoConfig limits = new ProtoConfig();
        limits.setSndSlotSize(1);
        ProtoInitializer initialize = ctx -> {
            ctx.addLastEncoder("close-encoder", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                    if (reply.open && src.hasMore() && dst.hasSlot()) {
                        assertTrue(dst.offerMessage(src.takeMessage()));

                        context.getChannel().close();
                    }
                    return ProtoStatus.Next;
                }
            });
            ctx.addLastDecoder("reply", reply);
        };
        if (StringUtils.equals(this.topology, "partition") || StringUtils.equals(this.topology, "nested")) {
            ProtoInitializer child = initialize;
            initialize = ctx -> {
                ProtoPartitionDuplex<ByteBuf, ByteBuf> partition = new ProtoPartitionDuplex<>((context, kind, value) -> PartitionKey.newKey("one"));
                partition.configDuplexer(null, child, null);
                ctx.addLast("partition", limits, partition);
            };
        }
        if (StringUtils.equals(this.topology, "route") || StringUtils.equals(this.topology, "nested")) {
            ProtoInitializer child = initialize;
            initialize = ctx -> {
                ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, src, dst) -> "one");
                route.addBranch("one", child);
                ctx.addLast("route", limits, route);
            };
        }
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initialize, VrtSoConfig.asServer());
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf bytes) {
                    wire.add(bytes.getString(0, bytes.readableBytes(), StandardCharsets.US_ASCII));
                }
            });
            channel.receiveData(ByteBuf.EMPTY);
            assertNotNull(reply.accepted);
            reply.accepted.get(3, TimeUnit.SECONDS);

            assertNotNull(reply.refused);
            assertInstanceOf(SoCloseException.class, reply.refused.getCause());
            assertEquals(1, reply.late.refCnt(), "rejected application data remains caller-owned");
            assertNotNull(reply.refusedEncoded);
            assertInstanceOf(SoCloseException.class, reply.refusedEncoded.getCause());
            assertEquals(0, reply.lateEncoded.refCnt());

            channel.close().get(3, TimeUnit.SECONDS);

            assertEquals(List.of("body"), wire);
            assertEquals(0, reply.body.refCnt());
        } finally {
            manager.shutdown();
            if (reply.body.refCnt() > 0) {
                reply.body.release();
            }
            if (reply.late.refCnt() > 0) {
                reply.late.release();
            }
            if (reply.lateEncoded.refCnt() > 0) {
                reply.lateEncoded.release();
            }
        }
    }

    private final class Reply implements ProtoHandler<ByteBuf, Object> {
        private final ByteBuf   body        = ByteBuf.wrap("body".getBytes(StandardCharsets.US_ASCII));
        private final ByteBuf   late        = ByteBuf.wrap(new byte[] { 1 });
        private final ByteBuf   lateEncoded = ByteBuf.wrap(new byte[] { 2 });
        private       boolean   open        = !StringUtils.equals(entry, "flush");
        private       Future<?> accepted;
        private       Future<?> refused;
        private       Future<?> refusedEncoded;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) {
            if (src.hasMore()) {
                src.skipMessage(src.queueSize());
                this.accepted = StringUtils.equals(entry, "encoded") ? context.sendEncoded(this.body) : context.sendData(this.body);
                if (StringUtils.equals(entry, "flush")) {
                    this.open = true;
                    this.accepted = context.flush();
                }
                this.refused = context.sendData(this.late);
                this.refusedEncoded = context.sendEncoded(this.lateEncoded);
            }
            return ProtoStatus.Next;
        }
    }
}
