/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.http.DefaultFullHttpResponse;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.nhttp.server.cors.CorsConfig;
import net.hasor.nhttp.server.cors.CorsHandler;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2CorsCompletedResponseTest {
    @Test
    public void uploadCancellationPreservesTheValidatedResponsePendingDelivery() throws Throwable {
        verify(false);
    }

    @Test
    public void uploadCancellationPreservesTheValidatedResponseStillQueuedAsInput() throws Throwable {
        verify(true);
    }

    private void verify(boolean queued) throws Throwable {
        CorsHandler handler = new CorsHandler(CorsConfig.builder().allowAnyOrigin().build());
        ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
        ProtoQueue<Object> dst = new ProtoQueue<>(1);
        ByteBuf body = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        HttpObject response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body.retain()).streamId(3);
        Http2ResetEvent reset = new Http2ResetEvent(3, Http2ErrorCode.NO_ERROR, true).remote(true);

        try {
            dst.offerMessage("occupied");
            src.offerMessage(response);
            if (!queued) {
                handler.onMessage(null, src, dst);
            }

            assertTrue(handler.onEvent(null, SoEventObject.of(null, Http2ResetEvent.class, reset)));
            assertEquals(2, body.refCnt(), "validated response reference must survive upload cancellation");

            // Free the occupied output slot so the held response can be delivered.
            dst.takeMessage();
            handler.onMessage(null, src, dst);
            assertSame(response, dst.takeMessage());
            response.release();
            assertEquals(1, body.refCnt());
        } finally {
            handler.onClose(null);
            src.clearAndRelease();
            dst.clearAndRelease();
            reset.release();
            while (body.refCnt() > 1)
                body.release();
            body.release();
        }
    }
}
