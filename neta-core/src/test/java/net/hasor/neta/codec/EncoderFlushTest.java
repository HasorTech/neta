/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.base64.Base64Duplex;
import net.hasor.neta.codec.base64.Base64Encoder;
import net.hasor.neta.codec.json.JsonDuplex;
import net.hasor.neta.codec.json.JsonEncoder;
import net.hasor.neta.codec.string.StringDuplex;
import net.hasor.neta.codec.string.StringEncoder;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EncoderFlushTest {
    private static Stream<Named<ProtoInitializer>> codecs() {
        return Stream.of(Named.of("Base64Encoder", ctx -> ctx.nextEncoder(new Base64Encoder())), Named.of("Base64Duplex", ctx -> ctx.nextDuplex(new Base64Duplex())), Named.of("JsonEncoder", ctx -> ctx.nextEncoder(new JsonEncoder())), Named.of("JsonDuplex", ctx -> ctx.nextDuplex(new JsonDuplex())), Named.of("StringEncoder", ctx -> ctx.nextEncoder(new StringEncoder())), Named.of("StringDuplex", ctx -> ctx.nextDuplex(new StringDuplex())), Named.of("QuicMessageByteBufEncoder", ctx -> ctx.nextEncoder(new QuicMessageByteBufEncoder())),
                Named.of("QuicMessageByteBufDuplex", ctx -> ctx.nextDuplex(new QuicMessageByteBufDuplex())), Named.of("SctpMessageByteBufEncoder", ctx -> ctx.nextEncoder(new SctpMessageByteBufEncoder())), Named.of("SctpMessageByteBufDuplex", ctx -> ctx.nextDuplex(new SctpMessageByteBufDuplex())), Named.of("UdtMessageByteBufEncoder", ctx -> ctx.nextEncoder(new UdtMessageByteBufEncoder())), Named.of("UdtMessageByteBufDuplex", ctx -> ctx.nextDuplex(new UdtMessageByteBufDuplex())));
    }

    @ParameterizedTest
    @MethodSource("codecs")
    void emptyFlushAndGracefulCloseReachTheTransportEncoder(ProtoInitializer codec) throws Exception {
        var flushes = new AtomicInteger();
        var farewells = new AtomicInteger();
        ProtoInitializer initializer = ctx -> {
            ctx.addLastEncoder("wire", new ProtoHandler<Object, ByteBuf>() {
                private boolean closing;

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() == SoCloseEvent.INSTANCE) {
                        this.closing = true;
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<ByteBuf> dst) {
                    if (this.closing) {
                        farewells.incrementAndGet();
                    } else {
                        flushes.incrementAndGet();
                    }
                    return ProtoStatus.Next;
                }
            });
            codec.config(ctx);
        };

        try (var manager = new NetManager()) {
            var channel = manager.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());
            int before = flushes.get();
            channel.flush().get(3, TimeUnit.SECONDS);
            assertTrue(flushes.get() > before, "Empty flush stopped before the wire encoder");
            channel.close().get(3, TimeUnit.SECONDS);
            assertTrue(farewells.get() > 0, "No send pass after SoCloseEvent");
        }
    }
}
