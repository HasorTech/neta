/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.PreparedBody;
import net.hasor.nhttp.request.Request;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ExpectationRetryTest {
    @Test
    void requestExceedingReplayCapacityKeepsTheFirstResponse() throws Exception {
        ByteBuf content = ByteBuf.wrap(new byte[256 * 1024 + 1]);
        try (ExpectationRetry retry = ExpectationRetry.forRequest(put(ContentBody.byteBuf(content)))) {
            assertNotNull(retry);
            PreparedBody initialBody = retry.initialRequest().body().prepare();
            initialBody.parts().forEach(ByteBuf::release);

            assertNull(retry.retryRequest(HttpStatus.EXPECTATION_FAILED.code()));
            assertEquals(0, content.refCnt());
        }
    }

    @Test
    void cancellationDuringPreparationPreventsCapture() throws Exception {
        ByteBuf content = ByteBuf.wrap(new byte[] { 42 });
        CountDownLatch preparing = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        ContentBody body = new ContentBody() {
            @Override
            protected PreparedBody doPrepare() throws IOException {
                preparing.countDown();
                try {
                    if (!finish.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("body preparation timed out");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                return PreparedBody.single(content, null, 1L);
            }
        };
        try (ExpectationRetry retry = ExpectationRetry.forRequest(put(body))) {
            assertNotNull(retry);
            var executor = Executors.newFixedThreadPool(2);
            try {
                var result = executor.submit(() -> retry.initialRequest().body().prepare());
                assertTrue(preparing.await(5, TimeUnit.SECONDS));

                executor.submit(retry::close).get(5, TimeUnit.SECONDS);
                finish.countDown();
                result.get(5, TimeUnit.SECONDS).parts().forEach(ByteBuf::release);

                assertNull(retry.retryRequest(HttpStatus.EXPECTATION_FAILED.code()));
                assertEquals(0, content.refCnt());
            } finally {
                finish.countDown();
                executor.shutdownNow();
            }
        }
    }

    private static Request put(ContentBody body) {
        return Request.of("http://localhost/item", builder -> builder.method(HttpMethod.PUT, body).header("Expect", "100-continue"));
    }
}
