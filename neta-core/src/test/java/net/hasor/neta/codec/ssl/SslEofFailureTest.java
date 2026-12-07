/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.SSLException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},consume={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class SslEofFailureTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String protocol : new String[] { "TLSv1.2", "TLSv1.3" })
            for (boolean consume : new boolean[] { false, true })
                result.add(new Object[] { protocol, consume });

        return result;
    }

    private final String  protocol;
    private final boolean consume;

    public SslEofFailureTest(String protocol, boolean consume) {
        this.protocol = protocol;
        this.consume = consume;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void eofFailureReleasesBlockedOutputAfterReportingTheCause() throws Throwable {
        verify(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void decryptedInputPrecedesDeferredEofFailureAndOutputRelease() throws Throwable {
        verify(true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void errorRecoveryCannotTurnTruncationIntoCleanEof() throws Throwable {
        verify(false, true);
    }

    private void verify(boolean plaintext) throws Throwable {
        verify(plaintext, false);
    }

    private void verify(boolean plaintext, boolean recover) throws Throwable {
        NetManager manager = new NetManager();
        CompletableFuture<NetChannel> peer = new CompletableFuture<>();
        CompletableFuture<Void> ready = new CompletableFuture<>();
        CountDownLatch inputBlocked = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        List<String> events = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        AtomicBoolean peerOutputClosed = new AtomicBoolean();
        ByteBuf held = ByteBuf.wrap(new byte[] { 7 });
        class Application implements ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf> {
            private boolean inputClosing;

            private volatile boolean      open;
            private          ProtoContext context;

            @Override
            public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                this.context = context;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                if (isRcv && event.getData() instanceof SoInputCloseEvent) {
                    ((SoInputCloseEvent) event.getData()).defer();
                    this.inputClosing = true;
                    return false;
                }

                if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).phase() == SslHandshakePhaseEnum.COMPLETE) {
                    ready.complete(null);
                }
                return true;
            }

            private ProtoStatus processMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                if (!isRcv) {
                    return ProtoStatus.Next;
                }
                if (!this.open && rcvUp.hasMore()) {
                    inputBlocked.countDown();
                    return ProtoStatus.Next;
                }

                while (rcvUp.hasMore()) {
                    ByteBuf bytes = rcvUp.takeMessage();
                    try {
                        assertEquals("valid", bytes.getString(0, bytes.readableBytes(), StandardCharsets.US_ASCII));
                        events.add("data");
                    } finally {
                        bytes.release();
                    }
                }

                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws Throwable {
                if (!(isRcv && this.inputClosing)) {
                    return this.processMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
                }

                events.add("eof");
                context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder holder) {
                events.add(isRcv ? "error" : "wrong-direction");
                errors.add(error);

                if (consume) {
                    holder.clear();
                    if (recover) {
                        TestReceiveEvent.publish(context);
                    }
                    return ProtoStatus.Stop;
                }

                if (recover) {
                    TestReceiveEvent.publish(context);
                }
                return ProtoStatus.Next;
            }
        }
        Application application = new Application();
        VrtSoConfig transport = VrtSoConfig.asDefault();
        transport.setAsynchronous(false);
        try {
            VrtSocketAddress address = new VrtSocketAddress(0, true);
            manager.bind(address, stack -> {
                peer.complete((NetChannel) stack.getChannel());
                stack.addLastEncoder("peer-output", (context, src, dst) -> {
                    if (peerOutputClosed.get()) {
                        src.skipMessage(src.queueSize());
                    } else {
                        while (src.hasMore() && dst.hasSlot())
                            dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
                stack.addLast("tls", new SslDuplex(SoSslUtils.sslConfig(protocol)));
                stack.addLastDecoder("discard", (context, src, dst) -> {
                    src.skipMessage(src.queueSize());
                    return ProtoStatus.Next;
                });
            }, transport);
            NetChannel channel = manager.connectSync(address, stack -> {
                stack.getChannel().subscribe(SubscribeMode.SYNC, payload -> {
                    if (payload.getError() != null) {
                        events.add("subscriber");
                        errors.add(payload.getError());
                    }
                });
                stack.getChannel().onClose(ignored -> {
                    events.add("close");
                    closed.countDown();
                });
                ProtoConfig capacity = new ProtoConfig();
                capacity.setRcvSlotSize(2);
                stack.addLast("tls", capacity, new SslDuplex(SoSslUtils.sslConfig(protocol)));
                stack.addLast("application", capacity, application);
            }, transport);
            ready.get(5, TimeUnit.SECONDS);
            channel.sendData(held.retain());
            assertEquals(2, held.refCnt());
            if (plaintext) {
                peer.get(5, TimeUnit.SECONDS).sendData(ByteBuf.wrap("valid".getBytes(StandardCharsets.US_ASCII))).get(5, TimeUnit.SECONDS);
                assertTrue(inputBlocked.await(5, TimeUnit.SECONDS));
            }
            // A transport EOF cannot be followed by the peer's TLS alert response.
            peerOutputClosed.set(true);
            channel.notifyInputClosed();
            if (plaintext) {
                assertFalse(channel.isClose(), "valid decrypted input was discarded");
                assertTrue(events.isEmpty(), events.toString());
                application.open = true;
                TestReceiveEvent.publish(application.context);
            }
            assertTrue(closed.await(5, TimeUnit.SECONDS), "fatal EOF waited for application output");
            synchronized (channel) {
                List<String> expected = new ArrayList<>();
                if (plaintext) {
                    expected.add("data");
                }
                expected.add("error");
                if (!consume) {
                    expected.add("subscriber");
                }
                expected.add("close");

                assertEquals(expected, events, errors.toString());
                assertEquals(consume ? 1 : 2, errors.size());
                Throwable original = errors.get(0);
                while (original != null && !(original instanceof SSLException))
                    original = original.getCause();
                assertNotNull(original, "missing original TLS error");
                if (!consume) {
                    Throwable published = errors.get(1);
                    while (published != null && !(published instanceof SSLException))
                        published = published.getCause();
                    assertSame(original, published);
                }
                assertEquals(1, held.refCnt());
                channel.notifyInputClosed();
                assertEquals(expected, events);
            }
        } finally {
            manager.shutdown();
            held.release(held.refCnt());
        }
    }
}
