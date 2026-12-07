/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import com.sun.management.ThreadMXBean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CompactHeaderStorageTest extends AbstractHttpTest {
    @Test
    public void emptyHeadersDoNotAcquireMetadata() {
        DefaultHttpHeaders[] empty = new DefaultHttpHeaders[1536];
        emptyHeaders(new DefaultHttpHeaders[3]);
        ThreadMXBean allocations = allocationMeter();
        long before = allocations == null ? 0 : allocations.getCurrentThreadAllocatedBytes();
        emptyHeaders(empty);
        if (allocations != null) {
            long bytes = allocations.getCurrentThreadAllocatedBytes() - before;
            assertTrue(bytes <= 128L * empty.length, "empty headers allocated backing metadata: " + bytes);
        }
        for (DefaultHttpHeaders headers : empty) {
            try {
                assertEquals(0, headers.headerSize());
                headers.release();
                assertEquals(0, headers.headerSize());
                headers.addHeader("Name", "value");
                assertEquals("value", headers.getString("name"));
            } finally {
                headers.release();
                assertEquals(0, headers.headerSize());
            }
        }
    }

    private static void emptyHeaders(DefaultHttpHeaders[] headers) {
        for (int i = 0; i < headers.length; i += 3) {
            headers[i] = new DefaultHttpHeaders();
            headers[i + 1] = new DefaultLastHttpHeaders();
            headers[i + 2] = new DefaultTrailerHttpHeaders();
        }
    }

    private static ThreadMXBean allocationMeter() {
        return ManagementFactory.getThreadMXBean() instanceof ThreadMXBean runtime && runtime.isThreadAllocatedMemoryEnabled() ? runtime : null;
    }

    @Test
    public void fieldSizeMatchesWireAfterReuseAndCaseInsensitiveRemoval() {
        HeaderEntryStore headersStore = new HeaderEntryStore(8);
        DefaultHttpHeaders headers = new DefaultHttpHeaders(headersStore);
        try {
            headers.addHeader("Previous", "different length");
            headers.clearHeader();
            headers.addHeader("X-Id", "one").addHeader("Keep", "two");
            assertHeaderWire(headers, "X-Id: one\r\nKeep: two\r\n");

            DefaultHttpHeaderEntry exposed = headersStore.get(0).retain();
            try {
                headers.removeHeader("X-iD");
                assertEquals("one", exposed.getValue());
                assertHeaderWire(headers, "Keep: two\r\n");
            } finally {
                exposed.release();
            }

            StringBuilder value = new StringBuilder("before");
            headers.addHeader("Mutable", value);
            value.append("-after");
            assertHeaderWire(headers, "Keep: two\r\nMutable: before-after\r\n");
        } finally {
            headers.release();
        }
    }

    private static void assertHeaderWire(DefaultHttpHeaders headers, String expected) {
        int size = Http1Writer.headersSize(headers);
        assertEquals(expected.length(), size);

        ByteBuf wire = ByteBuf.wrap(new byte[size], true);
        try {
            Http1Writer.headers(wire, headers, null);
            wire.markWriter();
            assertEquals(expected, wire.getString(0, wire.readableBytes(), StandardCharsets.ISO_8859_1));
        } finally {
            wire.release();
        }
    }

    @Test
    public void mutationOnlyMaterializesMatchingRowsAndRetainedEntriesSurvive() {
        byte[] bytes = "Name:42".getBytes(StandardCharsets.US_ASCII);
        ByteBuf source = ByteBuf.wrap(bytes);
        HeaderEntryStore headersStore = new HeaderEntryStore(8);
        DefaultHttpHeaders headers = new DefaultHttpHeaders(headersStore);
        DefaultHttpHeaderEntry retained = null;

        try {
            for (int i = 0; i < 4; i++)
                headers.addDecodedHeader(source, 0, 4, 5, 2);
            headers.setHeader("Other", "value");
            headers.removeHeader("missing");
            bytes[0] = 'G';
            assertEquals(List.of("42", "42", "42", "42"), headers.getValues("game"));
            assertNull(headers.getString("name"));
            retained = headersStore.get(0).retain();
            headers.setHeader("Game", "changed");

            assertEquals(2, headers.headerSize());
            assertEquals("changed", headers.getString("game"));
            assertEquals(1, retained.refCnt());
            assertEquals("42", retained.getValue());
            assertEquals("Game", retained.getName());
            assertEquals(1, source.refCnt());
        } finally {
            headers.release();
            if (retained != null) {
                retained.release();
            }
            assertEquals(1, source.refCnt());

            source.release();
        }
    }

    @Test
    public void capacityBoundariesReuseArraysWithoutKeepingPayloads() {
        ThreadMXBean allocations = allocationMeter();
        for (int count : new int[] { 4, 64, 65, 129 }) {
            ByteBuf source = ByteBuf.wrap("Name:42".getBytes(StandardCharsets.US_ASCII));
            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            try {
                for (int i = 0; i < 4; i++) {
                    fillAndRelease(headers, source, count);
                }
                long before = allocations == null ? 0 : allocations.getCurrentThreadAllocatedBytes();
                for (int i = 0; i < 128; i++) {
                    fillAndRelease(headers, source, count);
                }
                if (allocations != null) {
                    long bytes = allocations.getCurrentThreadAllocatedBytes() - before;
                    assertTrue(bytes < 8 * 1024, "recycled capacity for " + count + " rows allocated " + bytes + " bytes");
                }
                assertEquals(1, source.refCnt());
                assertEquals(0, headers.headerSize());
            } finally {
                headers.release();
                source.release();
            }
        }
    }

    private static void fillAndRelease(DefaultHttpHeaders headers, ByteBuf source, int count) {
        for (int i = 0; i < count; i++) {
            headers.addDecodedHeader(source, 0, 4, 5, 2);
        }
        assertEquals(count, headers.headerSize());
        headers.release();
    }

    @Test
    public void rawRowsTransferCopyAndObserveBackingChanges() {
        byte[] bytes = "Name:42".getBytes(StandardCharsets.US_ASCII);
        ByteBuf source = ByteBuf.wrap(bytes);
        DefaultHttpHeaders original = new DefaultHttpHeaders();
        DefaultHttpHeaders target = new DefaultHttpHeaders();
        DefaultHttpHeaders copy = new DefaultHttpHeaders();

        try {
            for (int i = 0; i < 129; i++)
                original.addDecodedHeader(source, 0, 4, 5, 2);
            target.addHeader("Other", "before");
            target.appendOrTransferHeaders(original);
            original.release();
            assertEquals(2, source.refCnt());
            bytes[0] = 'G';

            assertNull(target.getString("Name"));
            assertEquals("42", target.getString("Game"));
            copy.appendHeaders(target);
            assertEquals(1, source.refCnt());

            target.release();

            assertEquals(129, copy.getValues("game").size());
            assertEquals("before", copy.getString("other"));
        } finally {
            original.release();
            target.release();
            copy.release();
            assertEquals(1, source.refCnt());

            source.release();
        }
    }

    @Test
    public void emptyAndNonemptyTrailersAcrossEverySplitKeepEndMarker() throws Throwable {
        for (boolean request : new boolean[] { true, false }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    if (request) {
                        ctx.addLastDecoder("decoder", new HttpRequestDecoder());
                    } else {
                        ctx.addLastDecoder("decoder", new HttpResponseDecoder());
                    }
                }, request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                for (boolean nonempty : new boolean[] { false, true }) {
                    String wire = (request ? "POST / HTTP/1.1\r\nHost: example.test\r\n" : "HTTP/1.1 200 OK\r\n") + "Transfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n" + (nonempty ? "X-End: yes\r\n" : "") + "\r\n";
                    for (int split = 0; split <= wire.length(); split++) {
                        List<HttpObject> out = new ArrayList<>();
                        try {
                            out.addAll(receiveAndIntBound(pipe, ascii(wire.substring(0, split))));
                            out.addAll(receiveAndIntBound(pipe, ascii(wire.substring(split))));
                            assertTrue(pipe.channelInboundErrors().isEmpty());
                            int ends = 0, trailers = 0;

                            for (HttpObject item : out) {
                                if (item instanceof LastHttpContent) {
                                    ends++;
                                }
                                if (item instanceof TrailerHttpHeaders headers) {
                                    trailers++;
                                    assertEquals("yes", headers.getString("X-End"));
                                }
                            }

                            assertEquals(1, ends);
                            assertEquals(nonempty ? 1 : 0, trailers);
                        } finally {
                            free(out);
                        }
                    }
                }
            });
        }
    }
}
