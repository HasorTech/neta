/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.http.DefaultHttpContent;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2CleanupReentryTest {
    @Test
    public void decoderCleanupMayRepeatFromBodyRelease() {
        verify(true, false);
    }

    @Test
    public void decoderCleanupMayCloseAnotherStream() {
        verify(true, true);
    }

    @Test
    public void encoderCleanupMayRepeatFromBodyRelease() {
        verify(false, false);
    }

    @Test
    public void encoderCleanupMayCloseAnotherStream() {
        verify(false, true);
    }

    private void verify(boolean decoderFirst, boolean closeSibling) {
        Http2DecoderContent decoder = new Http2DecoderContent(false, null);
        Http2EncoderContent encoder = new Http2EncoderContent(false);
        ProtoQueue<HttpObject> input = new ProtoQueue<>(8);
        ByteBuf[] pins = new ByteBuf[3];
        AtomicInteger[] releases = new AtomicInteger[3];

        try {
            for (int index = 0; index < pins.length; index++) {
                int entry = index;
                long id = 1 + index * 2;
                pins[index] = ByteBuf.wrap(new byte[] { (byte) id });
                releases[index] = new AtomicInteger();
                Http2Stream stream = decoder.getOrCreateStream(id);
                stream.state(Http2StreamState.OPEN);
                Http2OutboundStream outbound = encoder.stream(stream, input);
                DefaultHttpContent content = new DefaultHttpContent(pins[index].retain()) {
                    @Override
                    public void release() {
                        if (releases[entry].incrementAndGet() != 1) {
                            return;
                        }

                        super.release();
                        if (entry != 0) {
                            return;
                        }

                        if (closeSibling) {
                            decoder.closeStream(3);
                        } else if (decoderFirst) {
                            decoder.releaseAll();
                        } else {
                            encoder.release();
                        }
                    }
                };
                content.streamId(id);
                assertTrue(input.offerMessage(content));
                input.drainToQueue(outbound.queueKey, 1);
            }

            if (decoderFirst) {
                decoder.releaseAll();
            } else {
                encoder.release();
            }
            for (int index = 0; index < pins.length; index++) {
                assertEquals(1, releases[index].get(), "one cleanup for each admitted object");
                assertEquals(1, pins[index].refCnt(), "caller pin survives");
            }

            // Repeat cleanup after the callbacks have run and check that each caller pin still owns one reference.
            decoder.releaseAll();
            encoder.release();
            assertFalse(encoder.hasStreams());
            for (int index = 0; index < pins.length; index++) {
                assertNull(decoder.getStream(1 + index * 2));
                assertEquals(1, releases[index].get());
            }
        } finally {
            input.clearAndRelease();
            decoder.releaseAll();
            encoder.release();
            for (ByteBuf pin : pins)
                if (pin != null) {
                    pin.release();
                }
        }
    }
}
