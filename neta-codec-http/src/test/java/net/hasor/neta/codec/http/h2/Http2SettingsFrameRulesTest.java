/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2SettingsFrameRulesTest extends Http2SettingsConformanceTestSupport {
    public Http2SettingsFrameRulesTest(boolean server) {
        super(server);
    }

    @Test
    public void localConfigurationAndReadOnlySnapshotsCannotChangeConnectionSettings() throws Throwable {
        autoCloseNeta(neta -> {
            Http2Settings local = new Http2Settings().headerTableSize(128).initialWindowSize(8192);
            Http2ObjectDuplex codec = new Http2ObjectDuplex(this.server, local);
            local.headerTableSize(0).initialWindowSize(0);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", codec), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            List<Http2Frame> output = receiveAndOutBound(pipe, settings());

            try {
                Http2Frame advertised = output.stream().filter(frame -> frame.type() == Http2FrameType.SETTINGS && !Http2Flags.ack(frame.flags())).findFirst().orElseThrow();
                boolean tableSeen = false;
                boolean windowSeen = false;
                ByteBuffer values = ByteBuffer.wrap(advertised.payload(), advertised.payloadOffset(), advertised.payloadLength());

                while (values.hasRemaining()) {
                    int key = values.getShort() & 0xffff;
                    int value = values.getInt();
                    if (key == Http2Settings.SETTINGS_HEADER_TABLE_SIZE) {
                        assertEquals(128, value);
                        tableSeen = true;
                    } else if (key == Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE) {
                        assertEquals(8192, value);
                        windowSeen = true;
                    }
                }

                assertTrue(tableSeen);
                assertTrue(windowSeen);
                Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
                state.localSettings().headerTableSize(0).initialWindowSize(0);

                assertEquals(128, state.localSettings().headerTableSize());
                assertEquals(8192, state.localSettings().initialWindowSize());
            } finally {
                free(output);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void everySettingsFrameGetsItsOwnAckIncludingEmptyFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings());
            List<Http2Frame> out = receiveAndOutBound(pipe, settings(), settings(0xeeee, 0xffffffffL), settings(Http2Settings.SETTINGS_MAX_CONCURRENT_STREAMS, 17));

            try {
                assertEquals(3, out.stream().filter(frame -> frame.type() == Http2FrameType.SETTINGS && Http2Flags.ack(frame.flags())).count());
                assertEquals(17, pipe.channel().findProtoContext(Http2Context.class).maxConcurrentStreams());
                assertTrue(pipe.channelInboundErrors().isEmpty());
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void settingsAndAcksMustUseStreamZero() throws Throwable {
        assertRejected(new Http2Frame(Http2FrameType.SETTINGS, Http2Flags.NONE, 1, new byte[0]), Http2ErrorCode.PROTOCOL_ERROR);
        assertRejected(new Http2Frame(Http2FrameType.SETTINGS, Http2Flags.ACK, 1, new byte[0]), Http2ErrorCode.PROTOCOL_ERROR);
    }

    @Test
    public void invalidSettingValuesUseTheirRequiredConnectionErrorCodes() throws Throwable {
        for (long value : new long[] { 2, 0xffffffffL }) {
            assertRejected(settings(Http2Settings.SETTINGS_ENABLE_PUSH, value), Http2ErrorCode.PROTOCOL_ERROR);
        }
        for (long value : new long[] { 0x80000000L, 0xffffffffL }) {
            assertRejected(settings(Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE, value), Http2ErrorCode.FLOW_CONTROL_ERROR);
        }
        for (long value : new long[] { 0, 16383, 16777216, 0xffffffffL }) {
            assertRejected(settings(Http2Settings.SETTINGS_MAX_FRAME_SIZE, value), Http2ErrorCode.PROTOCOL_ERROR);
        }
    }

    @Test
    public void malformedSettingsLengthsAreFrameSizeErrors() throws Throwable {
        assertRejected(Http2Frame.settings(0, new byte[5]), Http2ErrorCode.FRAME_SIZE_ERROR);
        assertRejected(Http2Frame.settings(Http2Flags.ACK, new byte[6]), Http2ErrorCode.FRAME_SIZE_ERROR);
    }

    @Test
    public void serverCannotEnablePushButClientCan() throws Throwable {
        if (!this.server) {
            assertRejected(settings(Http2Settings.SETTINGS_ENABLE_PUSH, 1), Http2ErrorCode.PROTOCOL_ERROR);
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings());
            List<Http2Frame> out = receiveAndOutBound(pipe, settings(Http2Settings.SETTINGS_ENABLE_PUSH, this.server ? 1 : 0));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertFalse(out.stream().anyMatch(frame -> frame.type() == Http2FrameType.GOAWAY));
                assertEquals(1, out.stream().filter(frame -> frame.type() == Http2FrameType.SETTINGS && Http2Flags.ack(frame.flags())).count());
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void repeatedParametersApplyInOrderAndPreserveUnsignedValues() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings());
            List<Http2Frame> out = receiveAndOutBound(pipe, settings(Http2Settings.SETTINGS_MAX_CONCURRENT_STREAMS, 1, Http2Settings.SETTINGS_MAX_CONCURRENT_STREAMS, 0xffffffffL, Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE, 0));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                Http2Context context = pipe.channel().findProtoContext(Http2Context.class);
                assertEquals(0xffffffffL, context.maxConcurrentStreams());
                assertEquals(0, context.initialWindowSize());
                assertEquals(1, out.stream().filter(frame -> frame.type() == Http2FrameType.SETTINGS && Http2Flags.ack(frame.flags())).count());
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }

    private void assertRejected(Http2Frame invalid, long code) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, new Http2Settings());
            List<Http2Frame> out = receiveAndOutBound(pipe, invalid);

            try {
                assertTrue(pipe.channel().isClose(), "invalid frame did not initiate close");
                pipe.channel().close().get(3, TimeUnit.SECONDS);
                out.addAll(receiveAndOutBound(pipe));
                Http2Frame goaway = out.stream().filter(frame -> frame.type() == Http2FrameType.GOAWAY).findFirst().orElse(null);
                assertNotNull(goaway, "GOAWAY missing for type=" + invalid.type() + " stream=" + invalid.streamId() + "; errors=" + pipe.channelInboundErrors());
                assertEquals(code, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                assertTrue(pipe.channelInbound().isEmpty());
            } finally {
                free(out);
                pipe.channel().closeNow();
            }
        });
    }
}
