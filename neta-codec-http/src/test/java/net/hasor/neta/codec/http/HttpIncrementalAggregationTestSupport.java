/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.function.Consumer;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

abstract class HttpIncrementalAggregationTestSupport extends AbstractHttpTest {
    class Harness implements AutoCloseable {
        private final boolean                   response;
        final         AbstractHttpAggregator<?> aggregator;
        final         ProtoQueue<HttpObject>    src = new ProtoQueue<>(-1);
        final         ProtoQueue<HttpObject>    dst = new ProtoQueue<>(1);
        final         VirtualPipe               pipe;
        ProtoContext          context;
        Consumer<HttpHeaders> afterHeadersClosed = headers -> {
        };

        Harness(NetManager neta, boolean response, int limit) throws Throwable {
            this.response = response;
            this.aggregator = response ? new HttpResponseAggregator(limit) {
                @Override
                public void onInit(String name, int poolSize, ProtoContext ctx) {
                    super.onInit(name, poolSize, ctx);
                    context = ctx;
                }

                @Override
                protected void onHeadersClosed(ProtoContext ctx, HttpResponse message, HttpHeaders headers, long contentLength) {
                    super.onHeadersClosed(ctx, message, headers, contentLength);
                    afterHeadersClosed.accept(headers);
                }
            } : new HttpRequestAggregator(limit) {
                @Override
                public void onInit(String name, int poolSize, ProtoContext ctx) {
                    super.onInit(name, poolSize, ctx);
                    context = ctx;
                }

                @Override
                protected void onHeadersClosed(ProtoContext ctx, HttpRequest message, HttpHeaders headers, long contentLength) {
                    super.onHeadersClosed(ctx, message, headers, contentLength);
                    afterHeadersClosed.accept(headers);
                }
            };
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLastDecoder("aggregate", this.aggregator), response ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            assertNotNull(this.context);
        }

        HttpObject start() {
            return this.response ? new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK) : new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/incremental");
        }

        ProtoStatus feed(HttpObject... parts) throws Throwable {
            assertTrue(this.src.offerMessage(parts));
            return this.run();
        }

        ProtoStatus run() throws Throwable {
            ProtoStatus status = this.aggregator.onMessage(this.context, this.src, this.dst);
            this.pipe.channel().flush().get(5, java.util.concurrent.TimeUnit.SECONDS);
            return status;
        }

        @Override
        public void close() {
            this.aggregator.onClose(this.context);
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
            free(receiveAndOutBound(this.pipe));
        }
    }

    static class CountingHeaders extends DefaultHttpHeaders {
        int releases;

        @Override
        public void release() {
            this.releases++;
            super.release();
        }
    }
}
