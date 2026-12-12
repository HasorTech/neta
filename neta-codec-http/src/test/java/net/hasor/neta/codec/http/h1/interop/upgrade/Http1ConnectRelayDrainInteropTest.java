/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.upgrade;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

public class Http1ConnectRelayDrainInteropTest {
    private static final int TAIL_BYTES = 82 * 1024 + 3;

    @ParameterizedTest(name = "HTTP/1.0: {0}, client closes first: {1}, reset: {2}, destination closed: {3}")
    @CsvSource({ "true, false, false, false", "true, true, false, false", "false, false, false, false", "false, true, false, false", "true, false, true, false", "true, true, true, false", "false, false, true, false", "false, true, true, false", "true, false, false, true", "true, true, false, true", "false, false, false, true", "false, true, false, true" })
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forwardsOutstandingTunnelBytesBeforeClosingBothConnections(boolean legacy, boolean clientClosesFirst, boolean reset, boolean destinationClosed) throws Exception {
        HttpVersion version = legacy ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
        NetManager relay = new NetManager();
        try (ServerSocket origin = new ServerSocket(); Socket client = new Socket()) {
            origin.bind(new InetSocketAddress("127.0.0.1", 0));
            origin.setSoTimeout(5000);
            String authority = "127.0.0.1:" + origin.getLocalPort();
            Capture frontend = new Capture(authority);
            Capture backend = new Capture(null);

            int port = relay.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
                context.addLast("http", new HttpServerDuplex());
                context.addLastDecoder("aggregate", new HttpRequestAggregator());
                context.addLastDecoder("application", frontend);
            }, TcpProvider.newConfig()).getListenPort();
            client.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            client.setSoTimeout(5000);
            String connect = "CONNECT " + authority + " " + version.text() + "\r\nHost: " + authority + "\r\n\r\n";
            client.getOutputStream().write(connect.getBytes(StandardCharsets.US_ASCII));

            NetChannel front = frontend.connected.get(5, TimeUnit.SECONDS);
            NetChannel back = relay.connectSync(origin.getLocalSocketAddress(), context -> {
                context.addLastDecoder("application", backend);
            }, TcpProvider.newConfig());
            try (Socket target = origin.accept()) {
                target.setSoTimeout(5000);
                front.sendData(new DefaultFullHttpResponse(version, HttpStatus.OK)).get(5, TimeUnit.SECONDS);
                byte[] responseHead = (version.text() + " 200 OK\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
                assertArrayEquals(responseHead, client.getInputStream().readNBytes(responseHead.length));
                assertTrue(front.findProtoContext(HttpContext.class).isTransparentMode());

                Socket source = clientClosesFirst ? client : target;
                Socket destination = clientClosesFirst ? target : client;
                Capture sourceCapture = clientClosesFirst ? frontend : backend;
                NetChannel sourceChannel = clientClosesFirst ? front : back;
                NetChannel destinationChannel = clientClosesFirst ? back : front;
                CompletableFuture<Throwable> readFailure = new CompletableFuture<>();
                sourceChannel.subscribe(payload -> payload.isInbound() && !payload.isSuccess(), SubscribeMode.SYNC, payload -> readFailure.complete(payload.getError()));

                byte[] tail = new byte[TAIL_BYTES];
                for (int i = 0; i < tail.length; i++) {
                    tail[i] = (byte) (i * 31);
                }
                source.getOutputStream().write(tail);
                byte[] pending;
                // Keep the tail at the intermediary until it observes how the source closed.
                if (reset) {
                    pending = sourceCapture.receivedTail.get(5, TimeUnit.SECONDS);
                    source.setSoLinger(true, 0);
                    source.close();
                    Throwable failure = readFailure.get(5, TimeUnit.SECONDS);
                    assertInstanceOf(SoRcvException.class, failure);
                    assertInstanceOf(IOException.class, failure.getCause());
                } else {
                    source.shutdownOutput();
                    pending = sourceCapture.inputEnded.get(5, TimeUnit.SECONDS);
                }
                assertArrayEquals(tail, pending);
                if (destinationClosed) {
                    CompletableFuture<Void> closed = new CompletableFuture<>();
                    destinationChannel.onClose(channel -> closed.complete(null));
                    destination.setSoLinger(true, 0);
                    destination.close();
                    closed.get(5, TimeUnit.SECONDS);
                    rejectAndReleaseTail(destinationChannel, pending, clientClosesFirst);
                } else {
                    ByteBuf data = ByteBuf.wrap(pending);
                    destinationChannel.sendData(clientClosesFirst ? data : DefaultHttpByteBuf.newInstance(data, 0)).get(5, TimeUnit.SECONDS);
                }

                var frontClosed = front.close();
                var backClosed = back.close();
                if (!destinationClosed) {
                    assertArrayEquals(tail, destination.getInputStream().readAllBytes());
                }
                if (!reset) {
                    assertEquals(-1, source.getInputStream().read());
                }
                frontClosed.get(5, TimeUnit.SECONDS);
                backClosed.get(5, TimeUnit.SECONDS);
            }
        } finally {
            relay.shutdown();
        }
    }

    private static void rejectAndReleaseTail(NetChannel destination, byte[] pending, boolean raw) {
        ByteBuf data = ByteBuf.wrap(pending);
        data.retain();
        try {
            Object message = raw ? data : DefaultHttpByteBuf.newInstance(data, 0);
            try {
                var write = destination.sendData(message);
                assertTrue(write.isDone());
                assertInstanceOf(SoCloseException.class, write.getCause());
                assertEquals(0, destination.getPendingSendBytes());
            } finally {
                // Admission failed before the destination took ownership.
                SoUtils.release(message);
            }
            assertEquals(1, data.refCnt(), "only the test observer still holds the undelivered bytes");
        } finally {
            data.release();
        }
    }

    private static final class Capture implements ProtoHandler<Object, Object> {
        private final String                        authority;
        private final CompletableFuture<NetChannel> connected    = new CompletableFuture<>();
        private final CompletableFuture<byte[]>     receivedTail = new CompletableFuture<>();
        private final CompletableFuture<byte[]>     inputEnded   = new CompletableFuture<>();
        private final ByteArrayOutputStream         data         = new ByteArrayOutputStream();

        private Capture(String authority) {
            this.authority = authority;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
            while (src.hasMore()) {
                Object item = src.takeMessage();
                try {
                    if (item instanceof FullHttpRequest request) {
                        assertEquals(HttpMethod.CONNECT, request.method());
                        assertEquals(this.authority, request.uri());
                        assertTrue(this.connected.complete((NetChannel) context.getChannel()));
                    } else {
                        ByteBuf buf = item instanceof HttpByteBuf raw ? raw.content() : assertInstanceOf(ByteBuf.class, item);
                        byte[] bytes = new byte[buf.readableBytes()];
                        buf.getBytes(buf.readerIndex(), bytes);
                        this.data.writeBytes(bytes);
                        if (this.data.size() == TAIL_BYTES) {
                            this.receivedTail.complete(this.data.toByteArray());
                        }
                    }
                } catch (Throwable failure) {
                    this.connected.completeExceptionally(failure);
                    this.receivedTail.completeExceptionally(failure);
                    this.inputEnded.completeExceptionally(failure);
                    throw failure;
                } finally {
                    SoUtils.release(item);
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof SoInputCloseEvent) {
                this.inputEnded.complete(this.data.toByteArray());
            }
            return true;
        }
    }
}
