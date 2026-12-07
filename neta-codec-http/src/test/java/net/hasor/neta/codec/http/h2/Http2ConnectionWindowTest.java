/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

/** 连接总额度独立于每个流的有界接收容量。 */
@Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class Http2ConnectionWindowTest extends AbstractHttp2Test {
    @Test
    void connectionCreditIsAdvertisedWithoutIncreasingStreamCredit() throws Throwable {
        for (boolean server : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                // 构造时快照配置，之后修改调用方设置不能改变线上窗口。
                Http2Settings local = Http2Settings.defaultLocalSettings(server).connectionWindowSize(1048576);
                Http2ObjectDuplex codec = new Http2ObjectDuplex(server, local);
                local.connectionWindowSize(65535);
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", codec), //
                        server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                List<Http2Frame> frames = receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]));

                try {
                    assertEquals(1048576 - 65535, credit(frames, 0));
                    for (Http2Frame frame : frames) {
                        if (frame.type() != Http2FrameType.SETTINGS || Http2Flags.ack(frame.flags())) {
                            continue;
                        }

                        ByteBuffer settings = ByteBuffer.wrap(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        while (settings.hasRemaining()) {
                            int key = settings.getShort() & 0xffff;
                            int value = settings.getInt();
                            if (key == Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE) {
                                assertEquals(65535, value);
                            }
                        }
                    }
                    Http2Settings applied = pipe.channel().findProtoContext(Http2DecoderContent.class).localSettings();
                    assertEquals(65535, applied.initialWindowSize());
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                } finally {
                    free(frames);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    void independentStreamsCanRetainMoreThanOneStreamWindowInTotal() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.openServer(neta);
            List<HttpObject> retained = new ArrayList<>();
            List<Http2Frame> credits = new ArrayList<>();

            try {
                // 两个流各保留 32KiB，总量超出默认连接窗口，但没有超出任何单流窗口。
                retained.addAll(receiveAndIntBound(pipe, //
                        Http2Frame.data(1, 0, new byte[16384]), Http2Frame.data(1, 0, new byte[16384]), //
                        Http2Frame.data(3, 0, new byte[16384]), Http2Frame.data(3, 0, new byte[16384])));
                assertEquals(4, retained.stream().filter(item -> item instanceof HttpContent).count());
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertFalse(pipe.channel().isClose());

                // 应用释放后只归还已消费的单流额度，连接额度仍未达到其独立归还阈值。
                free(retained);
                retained.clear();

                assertTrue(waitUntil(() -> {
                    credits.addAll(receiveAndOutBound(pipe));
                    return credit(credits, 1) == 32768 && credit(credits, 3) == 32768;
                }, 1000));
                assertEquals(0, credit(credits, 0));
            } finally {
                free(retained);
                free(credits);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    void enlargedConnectionWindowDoesNotPermitOverrunningOneStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.openServer(neta);
            List<HttpObject> retained = new ArrayList<>();
            List<Http2Frame> frames = new ArrayList<>();

            try {
                // 尚未消费的单流超过 65535 字节时仍须复位，不能借用连接总额度扩张单流缓存。
                retained.addAll(receiveAndIntBound(pipe, //
                        Http2Frame.data(1, 0, new byte[16384]), Http2Frame.data(1, 0, new byte[16384]), //
                        Http2Frame.data(1, 0, new byte[16384]), Http2Frame.data(1, 0, new byte[16384])));
                frames.addAll(receiveAndOutBound(pipe));

                assertTrue(frames.stream().anyMatch(frame -> frame.type() == Http2FrameType.RST_STREAM //
                        && frame.streamId() == 1 && errorCode(frame) == Http2ErrorCode.FLOW_CONTROL_ERROR));
                assertFalse(pipe.channel().isClose());

                // 违规流被隔离，另一条流仍能接收正文。
                List<HttpObject> surviving = receiveAndIntBound(pipe, Http2Frame.data(3, 0, new byte[1]));
                try {
                    assertEquals(1, surviving.stream().filter(item -> item instanceof HttpContent).count());
                } finally {
                    free(surviving);
                }
            } finally {
                free(retained);
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    void connectionWindowRejectsValuesBelowTheProtocolInitialCredit() {
        assertThrows(IllegalArgumentException.class, () -> new Http2Settings().connectionWindowSize(65534));
        assertThrows(IllegalArgumentException.class, () -> new Http2Settings().connectionWindowSize(0));
        Http2Settings maximum = new Http2Settings().connectionWindowSize(Integer.MAX_VALUE);
        assertEquals(Integer.MAX_VALUE, maximum.connectionWindowSize());
    }

    @Test
    void largerStreamWindowRetainsTheExistingConnectionWindowBehavior() {
        Http2Settings settings = new Http2Settings().initialWindowSize(2097152);
        assertEquals(2097152, settings.connectionWindowSize());
        assertEquals(2097152, new Http2Settings(settings).connectionWindowSize());
    }

    private VirtualPipe openServer(NetManager neta) throws Throwable {
        Http2Settings local = Http2Settings.defaultLocalSettings(true).connectionWindowSize(1048576);
        Http2ObjectDuplex codec = new Http2ObjectDuplex(true, local);
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", codec), VrtSoConfig.asServer());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck()));
        HpackEncoder peer = new HpackEncoder(4096);
        for (long stream : new long[] { 1, 3 }) {
            HttpHeaders headers = headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/");
            try {
                Http2Frame initial = Http2Frame.headers(stream, Http2Flags.END_HEADERS, peer.encode(headers));
                free(receiveAndIntBound(pipe, initial));
            } finally {
                headers.release();
            }
        }
        free(receiveAndOutBound(pipe));
        return pipe;
    }

    private static int credit(List<Http2Frame> frames, long stream) {
        int result = 0;
        for (Http2Frame frame : frames) {
            if (frame.type() == Http2FrameType.WINDOW_UPDATE && frame.streamId() == stream) {
                ByteBuffer payload = ByteBuffer.wrap(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                result += payload.getInt() & 0x7fffffff;
            }
        }

        return result;
    }

    private static int errorCode(Http2Frame frame) {
        return ByteBuffer.wrap(frame.payload(), frame.payloadOffset(), frame.payloadLength()).getInt();
    }
}
