/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.virtual;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class VrtTransferTest {
    private static class ObservedBuffer extends ByteBufProxy {
        private ByteBuf copy;

        ObservedBuffer() {
            super(ByteBufAllocator.DEFAULT.buffer(1));
            writeBytes(new byte[] { 42 });
            markWriter();
        }

        @Override
        public ByteBuf copy() {
            this.copy = super.copy();
            return this.copy.retain();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "source", "target", "transfer" })
    public void closingAnIncompleteBatchReleasesItsCopy(String endpoint) throws Exception {
        try (NetManager neta = new NetManager()) {
            ProtoInitializer initializer = ctx -> {
            };
            VrtChannel from = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asClient());
            VrtChannel to = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());
            VrtTransfer transfer = new VrtTransfer(neta);
            transfer.setBatchSize(2);
            transfer.linkTo(from, to, VrtTransfer.direct());
            ObservedBuffer input = new ObservedBuffer();
            from.sendData(input).get(3, TimeUnit.SECONDS);
            try {
                assertEquals(2, input.copy.refCnt());
                switch (endpoint) {
                    case "source" -> from.closeNow();
                    case "target" -> to.closeNow();
                    case "transfer" -> transfer.close();
                }
                assertEquals(1, input.copy.refCnt());
                transfer.close();
                assertEquals(1, input.copy.refCnt());
            } finally {
                input.copy.release();
            }
        }
    }

    @Test
    public void asyncPacketsEachReachConverterAndCloseReleasesItsNamedQueue() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        try (NetManager neta = new NetManager(config)) {
            ProtoInitializer initializer = ctx -> {
            };
            VrtChannel from = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asClient());
            VrtChannel to = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());
            VrtTransfer transfer = new VrtTransfer(neta, true);
            CompletableFuture<Void> resume = new CompletableFuture<>();
            AtomicInteger calls = new AtomicInteger();
            transfer.linkTo(from, to, (src, dst) -> {
                resume.orTimeout(5, TimeUnit.SECONDS).join();
                src.drainToQueue("deferred", 1);
                calls.incrementAndGet();
            });

            ObservedBuffer input = new ObservedBuffer();
            from.sendData(input).get(3, TimeUnit.SECONDS);
            try {
                var second = from.sendData("second");
                var third = from.sendData("third");
                resume.complete(null);
                second.get(3, TimeUnit.SECONDS);
                third.get(3, TimeUnit.SECONDS);
                ((SoContextService) neta.getContext()).submitSoTask(new SoDelayTask(0), to).get(3, TimeUnit.SECONDS);
                assertEquals(3, calls.get());
                assertEquals(2, input.copy.refCnt());
                transfer.close();
                assertEquals(1, input.copy.refCnt());
            } finally {
                resume.complete(null);
                input.copy.release();
            }
        }
    }

    @Test
    public void closeDuringConversionDefersCleanupAndDiscardsUndeliveredOutput() throws Exception {
        try (NetManager neta = new NetManager()) {
            ProtoInitializer initializer = ctx -> {
            };
            VrtChannel from = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asClient());
            VrtChannel to = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());
            VrtTransfer transfer = new VrtTransfer(neta);
            AtomicInteger deliveries = new AtomicInteger();
            to.subscribe(PlayLoad::isInbound, payload -> deliveries.incrementAndGet());
            CompletableFuture<Void> converted = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            transfer.linkTo(from, to, (src, dst) -> {
                VrtTransfer.direct().doTransfer(src, dst);
                converted.complete(null);
                resume.orTimeout(5, TimeUnit.SECONDS).join();
            });

            ObservedBuffer input = new ObservedBuffer();
            var sending = CompletableFuture.supplyAsync(() -> from.sendData(input));
            converted.get(3, TimeUnit.SECONDS);
            try {
                transfer.close();
                assertEquals(2, input.copy.refCnt(), "the converter still owns its queues");
                resume.complete(null);
                sending.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);
                to.whenEventsDelivered().get(3, TimeUnit.SECONDS);
                assertEquals(0, deliveries.get());
                assertEquals(1, input.copy.refCnt());
            } finally {
                resume.complete(null);
                input.copy.release();
            }
        }
    }

    @Test
    public void closeFromDeliveryStopsForwardingAndRejectsNewLinks() throws Exception {
        try (NetManager neta = new NetManager()) {
            ProtoInitializer initializer = ctx -> {
            };
            VrtChannel from = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asClient());
            VrtChannel to = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());
            VrtTransfer transfer = new VrtTransfer(neta);
            transfer.linkTo(from, to, VrtTransfer.direct());

            List<Object> received = new ArrayList<>();
            to.subscribe(PlayLoad::isInbound, payload -> {
                received.add(payload.getData());
                transfer.close();
            });

            from.sendData("first").get(3, TimeUnit.SECONDS);
            to.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            from.sendData("second").get(3, TimeUnit.SECONDS);
            to.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("first"), received);
            transfer.close();
            assertThrows(SocketException.class, () -> transfer.linkTo(from, to, VrtTransfer.direct()));
        }
    }

    @Test
    public void echoTest_1() throws Throwable {
        ProtoInitializer serverProto = ctx -> ctx.nextDecoder(new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) {
                while (src.hasMore()) {
                    context.sendData("Echo " + src.takeMessage());
                }
                return ProtoStatus.Stop;
            }
        });
        ProtoInitializer clientProto = ctx -> {
        };

        // server and client
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), serverProto, VrtSoConfig.asDefault());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), clientProto, VrtSoConfig.asDefault());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.direct());
        transfer.linkTo(server, client, VrtTransfer.direct());

        //
        List<String> rcv = new ArrayList<>();
        client.subscribe(PlayLoad::isInbound, d -> rcv.add((String) d.getData()));

        client.sendData("Hello Vrt").get(3, TimeUnit.SECONDS);
        client.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert StringUtils.equals(rcv.get(0), "Echo Hello Vrt");

        neta.shutdown();
    }

    @Test
    public void echoTest_2() throws Throwable {
        ProtoInitializer serverProto = ctx -> ctx.nextDuplex(new ProtoDuplex<String, String, String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv,  //
                    ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown,//
                    ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) {
                if (isRcv) {
                    while (rcvUp.hasMore()) {
                        sndDown.offerMessage("Echo " + rcvUp.takeMessage());
                    }
                }
                return ProtoStatus.Next;
            }
        });
        ProtoInitializer clientProto = ctx -> {
        };

        // server and client
        NetManager neta = new NetManager();
        VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), serverProto, VrtSoConfig.asDefault());
        VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), clientProto, VrtSoConfig.asDefault());

        // transfer channel
        VrtTransfer transfer = new VrtTransfer(neta);
        transfer.linkTo(client, server, VrtTransfer.direct());
        transfer.linkTo(server, client, VrtTransfer.direct());

        //
        List<String> rcv = new ArrayList<>();
        client.subscribe(PlayLoad::isInbound, d -> rcv.add((String) d.getData()));

        client.sendData("Hello Vrt").get(3, TimeUnit.SECONDS);
        client.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        assert StringUtils.equals(rcv.get(0), "Echo Hello Vrt");

        neta.shutdown();
    }
}
