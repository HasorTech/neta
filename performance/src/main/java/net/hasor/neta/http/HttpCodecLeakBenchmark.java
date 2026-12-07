/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.http;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.leak.LeakMetricSnapshot;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

@Fork(1)
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.Throughput)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 2)
public class HttpCodecLeakBenchmark {
    private static final byte[] BODY = "{\"name\":\"neta\",\"size\":1024}".getBytes(StandardCharsets.UTF_8);

    private NetManager         neta;
    private VrtChannel         channel;
    private LeakMetricSnapshot before;

    @Setup(Level.Trial)
    public void setupTrial() throws IOException {
        NetConfig config = new NetConfig();
        config.setBufAllocator(ByteBufAllocator.DEFAULT);
        NetManager manager = new NetManager(config);
        try {
            this.channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(101),
                    ctx -> ctx.addLastEncoder("http-request", new HttpRequestEncoder()), VrtSoConfig.asClient());
            this.neta = manager;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                manager.shutdown();
            } catch (IOException shutdownFailure) {
                failure.addSuppressed(shutdownFailure);
            }
            throw failure;
        }
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws IOException {
        if (this.neta != null) {
            this.neta.shutdown();
        }
    }

    @Setup(Level.Iteration)
    public void captureBaseline() {
        this.before = LeakMetricSnapshot.capture(ByteBufAllocator.DEFAULT.metric());
    }

    @TearDown(Level.Iteration)
    public void assertNoLeak() {
        this.before.assertRestored(ByteBufAllocator.DEFAULT.metric(), getClass().getSimpleName());
    }

    @Benchmark
    public int encodeFullRequest() throws Throwable {
        ByteBuf body = trackedBody(BODY);
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/api/items", body);
        request.addHeader(HttpHeaderNames.HOST, "example.com");
        request.addHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON);
        request.addHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(BODY.length));

        return releaseOutbound(this.channel.sendDataAndReturning(request));
    }

    @Benchmark
    public int encodeChunkedRequest() throws Throwable {
        DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/api/chunked");
        HttpHeaders headers = new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.HOST, "example.com")
                .addHeader(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        DefaultHttpContent first = new DefaultHttpContent(trackedBody("Wiki".getBytes(StandardCharsets.US_ASCII)));
        DefaultLastHttpContent last = new DefaultLastHttpContent(trackedBody("pedia".getBytes(StandardCharsets.US_ASCII)));
        return releaseOutbound(this.channel.sendDataAndReturning(request, headers, first, last));
    }

    private static ByteBuf trackedBody(byte[] data) {
        ByteBuf body = ByteBufAllocator.DEFAULT.buffer(data.length, data.length);
        body.writeBytes(data, 0, data.length);
        body.markWriter();
        return body;
    }

    private static int releaseOutbound(Object[] output) {
        int totalBytes = 0;
        for (Object message : output) {
            ByteBuf buffer = (ByteBuf) message;
            totalBytes += buffer.readableBytes();
            buffer.release();
        }

        if (totalBytes == 0) {
            throw new IllegalStateException("HTTP request encoder produced no bytes");
        }
        return totalBytes;
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder().include(HttpCodecLeakBenchmark.class.getSimpleName()).build();
        new Runner(opt).run();
    }
}
