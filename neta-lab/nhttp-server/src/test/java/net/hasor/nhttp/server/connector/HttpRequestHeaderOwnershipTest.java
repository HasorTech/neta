/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "version={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestHeaderOwnershipTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { HttpVersion.HTTP_1_0 }, { HttpVersion.HTTP_1_1 }, { HttpVersion.HTTP_2_0 } });
    }

    private final HttpVersion version;

    public HttpRequestHeaderOwnershipTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void copiedSourceHeaderBlockIsReleasedImmediately() throws Throwable {
        try (Harness h = new Harness()) {
            DefaultHttpHeaderEntry entry = new DefaultHttpHeaderEntry("x-source", "value");
            DefaultHttpHeaders block = new DefaultHttpHeaders();
            block.addHeaderEntry(entry);
            h.channel.receiveData(h.line, block);

            assertEquals(0, block.headerSize());
            assertEquals(0, entry.refCnt());
            assertEquals(this.version, h.line.protocolVersion());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void terminalSourceIsReleasedWithoutInvalidatingContainerFields() throws Throwable {
        try (Harness h = new Harness()) {
            DefaultLastHttpHeaders last = headers();
            h.channel.receiveData(h.line, last);
            HeaderOwnershipFixture.Request request = h.fixture.requests.poll(1, TimeUnit.SECONDS);
            assertNotNull(request);
            assertEquals(0, last.headerSize());
            assertEquals(List.of("first", "second"), request.headers.getValues("x-source"));
            assertEquals(this.version, request.line.protocolVersion());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingAnUndispatchedRequestReleasesItsLine() throws Throwable {
        try (Harness h = new Harness()) {
            h.channel.receiveData(h.line, new DefaultHttpHeaders().addHeader("x-source", "value"));
            h.channel.close().get(3, TimeUnit.SECONDS);

            assertNull(h.line.protocolVersion());
            assertTrue(h.fixture.requests.isEmpty());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sourceHeadersWithoutAPendingRequestAreReleased() throws Throwable {
        try (Harness h = new Harness()) {
            DefaultLastHttpHeaders last = headers();
            h.channel.receiveData(last);

            assertEquals(0, last.headerSize());
            assertTrue(h.fixture.requests.isEmpty());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unexposedTrailersAreReleasedWithoutChangingInitialFields() throws Throwable {
        try (Harness h = new Harness()) {
            h.channel.receiveData(h.line, headers());
            HeaderOwnershipFixture.Request request = h.fixture.requests.poll(1, TimeUnit.SECONDS);
            assertNotNull(request);

            DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
            trailers.addHeader("x-trailer", "terminal");
            h.channel.receiveData(trailers);

            assertEquals(0, trailers.headerSize());
            assertEquals(List.of("first", "second"), request.headers.getValues("x-source"));
            assertFalse(request.headers.containsHeader("x-trailer"));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedDispatchReleasesUntransferredMetadata() throws Throwable {
        try (Harness h = new Harness()) {
            h.fixture.rejectDispatch = true;
            h.channel.receiveData(h.line, headers());
            HeaderOwnershipFixture.Request request = h.fixture.requests.poll(1, TimeUnit.SECONDS);
            assertNotNull(request);
            assertNull(request.line.protocolVersion());
            assertEquals(0, request.headers.headerSize());
            assertNull(request.body.read(1, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseDoesNotReclaimDispatchedMetadata() throws Throwable {
        try (Harness h = new Harness()) {
            h.channel.receiveData(h.line, headers());
            HeaderOwnershipFixture.Request request = h.fixture.requests.poll(1, TimeUnit.SECONDS);
            assertNotNull(request);
            h.channel.close().get(3, TimeUnit.SECONDS);

            assertEquals(this.version, request.line.protocolVersion());
            assertEquals(List.of("first", "second"), request.headers.getValues("x-source"));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void continueSchedulingFailureDoesNotReclaimDispatchedMetadata() throws Throwable {
        try (Harness h = new Harness()) {
            h.fixture.rejectContinue = true;
            DefaultLastHttpHeaders headers = headers();
            headers.addHeader("expect", "100-continue");
            h.channel.receiveData(h.line, headers);
            HeaderOwnershipFixture.Request request = h.fixture.requests.poll(1, TimeUnit.SECONDS);
            assertNotNull(request);
            assertEquals(this.version, request.line.protocolVersion());
            assertEquals(List.of("first", "second"), request.headers.getValues("x-source"));
            assertEquals(0, headers.headerSize());
        }
    }

    private static DefaultLastHttpHeaders headers() {
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader("x-source", "first", true);
        headers.addHeader("x-source", "second");
        return headers;
    }

    private final class Harness implements AutoCloseable {
        private final NetManager             manager = new NetManager();
        private final HeaderOwnershipFixture fixture = new HeaderOwnershipFixture();
        private final DefaultHttpRequest     line    = new DefaultHttpRequest(version, HttpMethod.POST, "/upload");
        private final VrtChannel             channel;

        private Harness() throws Throwable {
            this.line.streamId(version.majorVersion() >= 2 ? 3 : 0);
            this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), this.fixture.initializer(ServerConfig.builder().build(), false), VrtSoConfig.asServer());
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
            this.fixture.close();
            this.line.release();
        }
    }
}
