/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLHandshakeException;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "protocol={0},receive={1},consume={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class SslHandshakeFailureTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String protocol : new String[] { SslProtocol.TLS_v1_2, SslProtocol.TLS_v1_3 }) {
            for (boolean receive : new boolean[] { false, true }) {
                for (boolean consume : new boolean[] { false, true }) {
                    cases.add(new Object[] { protocol, receive, consume });
                }
            }
        }

        return cases;
    }

    private final String  protocol;
    private final boolean receive;
    private final boolean consume;

    public SslHandshakeFailureTest(String protocol, boolean receive, boolean consume) {
        this.protocol = protocol;
        this.receive = receive;
        this.consume = consume;
    }

    @Test
    public void failureTravelsThroughItsErrorPipelineBeforeTerminalClose() throws Throwable {
        SslConfig client = SoSslUtils.sslConfig(protocol);
        SslConfig server = SoSslUtils.sslConfig(receive ? (StringUtils.equals(SslProtocol.TLS_v1_2, protocol) ? SslProtocol.TLS_v1_3 : SslProtocol.TLS_v1_2) : protocol);
        if (!receive) {
            client.setCiphers(new String[0]);
        }

        List<String> events = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        CountDownLatch closed = new CountDownLatch(1);
        VrtSoConfig transport = VrtSoConfig.asDefault();
        transport.setAsynchronous(false);
        NetManager manager = new NetManager();

        try {
            VrtSocketAddress address = new VrtSocketAddress(0, true);
            manager.bind(address, pipeline(server, receive, events, errors, closed), transport);
            try {
                manager.connectSync(address, pipeline(client, !receive, events, errors, closed), transport);
            } catch (SoConnectException | ClosedChannelException earlyClose) {
                // The intentional handshake failure can close the channel before connect completes.
                // Only accept an early close after the observed TLS error reached its handler.
                if (errors.isEmpty() || earlyClose instanceof SoConnectException && !"channel closed during connection initialization".equals(earlyClose.getMessage())) {
                    throw earlyClose;
                }
            }

            assertTrue(closed.await(5, TimeUnit.SECONDS), "failed TLS channel must close and finish pending notifications");
            assertEquals("handler", events.get(0));
            assertTrue(events.contains("close"));
            assertEquals(consume ? 2 : 3, events.size());
            assertEquals(!consume, events.contains("subscriber"));
            assertEquals(consume ? 1 : 2, errors.size());
            for (Throwable error : errors) {
                Throwable cause = error;
                while (cause != null && !(cause instanceof SSLHandshakeException)) {
                    cause = cause.getCause();
                }
                assertNotNull(cause, "missing original handshake failure: " + error);
            }
        } finally {
            manager.shutdown();
        }
    }

    private ProtoInitializer pipeline(SslConfig config, boolean observed, List<String> events, List<Throwable> errors, CountDownLatch closed) {
        return stack -> {
            ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf> observer = new ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf>() {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                    context.getChannel().subscribe(payload -> {
                        if (payload.getError() != null) {
                            events.add("subscriber");
                            errors.add(payload.getError());
                        }
                    });
                    context.getChannel().onClose(channel -> {
                        events.add("close");
                        // Transport close and async delivery are independent. Observe only events published by close.
                        ((NetChannel) channel).whenEventsDelivered().thenRun(closed::countDown);
                    });
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                    ProtoRcvQueue<ByteBuf> src = isRcv ? rcvUp : sndUp;
                    ProtoSndQueue<ByteBuf> dst = isRcv ? rcvDown : sndDown;

                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }

                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder holder) {
                    events.add(isRcv == receive ? "handler" : "wrong-direction");
                    errors.add(error);

                    if (consume) {
                        holder.clear();
                        return ProtoStatus.Stop;
                    }

                    return ProtoStatus.Next;
                }
            };
            if (observed && !receive) {
                stack.addLast("observer", observer);
            }
            stack.addLast("ssl", new SslDuplex(config));
            if (observed && receive) {
                stack.addLast("observer", observer);
            }
        };
    }
}
