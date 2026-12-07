/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.request;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartBodyOwnershipTest extends RequestHttpObjectTestSupport {
    @Test
    public void cleanupFailureReleasesLaterFragmentsAndPreservesThePrimaryFailure() throws Exception {
        for (boolean failRead : new boolean[] { false, true }) {
            IllegalStateException readFailure = new IllegalStateException("injected copy failure");
            IllegalStateException releaseFailure = new IllegalStateException("injected release failure");
            ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
            ByteBuf second = ByteBuf.wrap(new byte[] { 2 });
            ByteBuf failing = new ByteBufProxy(first) {
                @Override
                public int getBytes(int offset, byte[] bytes, int start, int length) {
                    if (failRead) {
                        throw readFailure;
                    }
                    return super.getBytes(offset, bytes, start, length);
                }

                @Override
                public boolean release() {
                    super.release();
                    throw releaseFailure;
                }
            };
            ContentBody content = new ContentBody() {
                @Override
                protected PreparedBody doPrepare() {
                    return PreparedBody.ofParts(Arrays.asList(failing, second), null, null);
                }
            };

            try {
                MultipartBody body = MultipartBody.builder().part("file", "data.bin", content).build();
                Throwable failure = assertThrows(IllegalStateException.class, body::prepare);
                assertSame(failRead ? readFailure : releaseFailure, failure);
                if (failRead) {
                    assertArrayEquals(new Throwable[] { releaseFailure }, failure.getSuppressed());
                }

                assertEquals(0, first.refCnt());
                assertEquals(0, second.refCnt());
            } finally {
                while (first.refCnt() > 0)
                    first.release();
                while (second.refCnt() > 0)
                    second.release();
            }
        }
    }

    @Test
    public void flattenBorrowsReadableRegionsWithoutConsumingOrReleasingThem() throws Exception {
        ByteBuf heap = ByteBuf.wrap("prefixfirst".getBytes(StandardCharsets.US_ASCII));
        ByteBuffer direct = ByteBuffer.allocateDirect(12);
        direct.put("prefixsecond".getBytes(StandardCharsets.US_ASCII)).flip();
        ByteBuf readOnly = ByteBuf.wrap(direct.asReadOnlyBuffer());
        heap.skipReadableBytes(6);
        readOnly.skipReadableBytes(6);
        try {
            assertArrayEquals("firstsecond".getBytes(StandardCharsets.US_ASCII), ContentBodySupport.flatten(Arrays.asList(heap, null, ByteBuf.EMPTY, readOnly)));
            assertEquals(6, heap.readerIndex());
            assertEquals(6, readOnly.readerIndex());
            assertEquals(1, heap.refCnt());
            assertEquals(1, readOnly.refCnt());
        } finally {
            heap.release();
            readOnly.release();
        }
    }

    @Test
    public void ordinaryByteBufBodyTransfersItsReferenceToHttpContent() throws Exception {
        ByteBuf input = ByteBuf.wrap("value".getBytes(StandardCharsets.US_ASCII));
        HttpObject[] output = write(new Request.Builder().url("http://localhost/upload").post(ContentBody.byteBuf(input)).build());

        try {
            assertSame(input, contents(output).get(0).content());
            assertEquals(1, input.refCnt());
        } finally {
            release(output);
        }
        assertEquals(0, input.refCnt());
    }

    @Test
    public void multipartCopiesTheReadableRegionAndReleasesOnlyItsTransferredReference() throws Exception {
        ByteBuf input = ByteBuf.wrap("prefixvalue".getBytes(StandardCharsets.US_ASCII));
        input.skipReadableBytes(6);
        input.retain();
        PreparedBody output = null;
        try {
            output = MultipartBody.builder().part("file", "data.txt", ContentBody.byteBuf(input)).build().prepare();
            String wire = new String(ContentBodySupport.flatten(output.parts()), StandardCharsets.UTF_8);
            assertTrue(wire.contains("\r\n\r\nvalue\r\n"), wire);
            assertFalse(wire.contains("prefix"), wire);
            assertEquals(6, input.readerIndex());
            assertEquals(1, input.refCnt());
        } finally {
            if (output != null) {
                output.parts().forEach(ByteBuf::release);
            }
            while (input.refCnt() > 0)
                input.release();
        }
    }

    @Test
    public void invalidMetadataStillReleasesPreparedPayloads() throws Exception {
        ByteBuf input = ByteBuf.wrap("value".getBytes(StandardCharsets.US_ASCII));
        input.retain();
        try {
            MultipartBody body = MultipartBody.builder().part("file", "bad\r\nX: value", ContentBody.byteBuf(input)).build();
            assertThrows(IllegalArgumentException.class, body::prepare);
            assertEquals(1, input.refCnt());
            assertEquals(0, input.readerIndex());
        } finally {
            while (input.refCnt() > 0)
                input.release();
        }
    }

    @Test
    public void copyingAFilePartDoesNotLeaveItsIntermediateBufferAllocated() throws Exception {
        Path file = Files.createTempFile("nhttp-multipart-", ".txt");
        Files.writeString(file, "value");
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        PreparedBody output = null;

        try {
            output = MultipartBody.builder().file("file", file.toFile()).build().prepare();
            assertTrue(new String(ContentBodySupport.flatten(output.parts()), StandardCharsets.UTF_8).contains("\r\n\r\nvalue\r\n"));
        } finally {
            if (output != null) {
                output.parts().forEach(ByteBuf::release);
            }
            Files.deleteIfExists(file);
        }

        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }
}
