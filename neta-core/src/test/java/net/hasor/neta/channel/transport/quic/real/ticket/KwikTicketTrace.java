/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import tech.kwik.agent15.extension.ClientHelloPreSharedKeyExtension;
import tech.kwik.agent15.extension.EarlyDataExtension;
import tech.kwik.agent15.extension.ServerPreSharedKeyExtension;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.ServerHello;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.frame.NewTokenFrame;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.RetryPacket;
import static org.junit.jupiter.api.Assertions.*;

public class KwikTicketTrace extends NullLogger {
    private final boolean                        kwikClient;
    private final AtomicReference<RetryPacket>   retry     = new AtomicReference<>();
    private final LinkedBlockingQueue<byte[]>    newTokens = new LinkedBlockingQueue<>();
    private final AtomicReference<InitialPacket> first     = new AtomicReference<>();
    private final AtomicReference<InitialPacket> answer    = new AtomicReference<>();
    private final CompletableFuture<Void>        failed    = new CompletableFuture<>();

    public KwikTicketTrace(boolean kwikClient) {
        this.kwikClient = kwikClient;
    }

    @Override
    public void received(Instant time, int datagram, QuicPacket packet) {
        rememberHello(packet, kwikClient ? answer : first);
        if (kwikClient) {
            if (packet instanceof RetryPacket retried) {
                retry.set(retried);
            }
            rememberTokens(packet);
        }
    }

    @Override
    public void sent(Instant time, List<QuicPacket> packets) {
        for (var packet : packets) {
            rememberHello(packet, kwikClient ? first : answer);
            if (!kwikClient) {
                rememberTokens(packet);
            }
        }
    }

    private void rememberTokens(QuicPacket packet) {
        for (var frame : packet.getFrames()) {
            if (frame instanceof NewTokenFrame token) {
                newTokens.add(token.getToken());
            }
        }
    }

    private static void rememberHello(QuicPacket packet, AtomicReference<InitialPacket> target) {
        if (packet instanceof InitialPacket initial && initial.getFrames().stream().anyMatch(frame -> frame instanceof CryptoFrame crypto && crypto.getOffset() == 0)) {
            target.compareAndSet(null, initial);
        }
    }

    public byte[] awaitAddressToken() throws InterruptedException {
        return this.newTokens.poll(3, TimeUnit.SECONDS);
    }

    public void failExchange(Throwable failure) {
        this.failed.completeExceptionally(failure);
    }

    public void rememberClientHello(InitialPacket packet) {
        rememberHello(packet, this.first);
    }

    public void clear() {
        first.set(null);
        answer.set(null);
        newTokens.clear();
    }

    public byte[] verify(QuicVersion original, QuicVersion selected, boolean offered, boolean resumed, byte[] token) throws Exception {
        failed.getNow(null);
        assertNull(retry.get(), "address token must not trigger Retry");
        var client = first.get();
        var server = answer.get();
        assertNotNull(client, "missing client Initial");
        assertNotNull(server, "missing server Initial");
        assertEquals(Version.of(original), client.getVersion());
        assertEquals(Version.of(selected), server.getVersion());
        assertArrayEquals(token, client.getToken() == null ? new byte[0] : client.getToken());
        var hello = ClientHello.parse(helloBytes(client), null);
        var offers = hello.getExtensions().stream().filter(ClientHelloPreSharedKeyExtension.class::isInstance).map(ClientHelloPreSharedKeyExtension.class::cast).toList();
        assertEquals(offered ? 1 : 0, offers.size());
        if (offered) {
            var psk = offers.get(0);
            assertEquals(1, psk.getIdentities().size());
            assertEquals(1, psk.getBinders().size());
            var binder = psk.getBinders().get(0).getHmac();
            assertFalse(Arrays.equals(new byte[binder.length], binder));
        }
        assertFalse(hello.getExtensions().stream().anyMatch(EarlyDataExtension.class::isInstance));
        var bytes = helloBytes(server);
        var selectedHello = assertInstanceOf(ServerHello.class, ServerHello.parse(bytes, bytes.remaining()));
        assertEquals(resumed, selectedHello.getExtensions().stream().anyMatch(ServerPreSharedKeyExtension.class::isInstance));
        return offered ? offers.get(0).getIdentities().get(0).getIdentity() : null;
    }

    private static ByteBuffer helloBytes(InitialPacket packet) {
        return packet.getFrames().stream().filter(CryptoFrame.class::isInstance).map(CryptoFrame.class::cast).filter(frame -> frame.getOffset() == 0).map(frame -> ByteBuffer.wrap(frame.getStreamData())).findFirst().orElseThrow();
    }
}
