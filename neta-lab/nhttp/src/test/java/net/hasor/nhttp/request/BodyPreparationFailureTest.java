/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.request;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class BodyPreparationFailureTest {
    @Test
    public void failureCleanupContinuesAfterAFragmentReleaseThrows() {
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });
        IOException original = new IOException("read");
        AssertionError cleanup = new AssertionError("release");
        ByteBuf failing = new ByteBufProxy(first) {
            @Override
            public boolean release() {
                super.release();
                throw cleanup;
            }
        };

        try {
            ContentBodySupport.releaseOnFailure(Arrays.asList(failing, second), original);
            assertArrayEquals(new Throwable[] { cleanup }, original.getSuppressed());
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
        } finally {
            while (first.refCnt() > 0)
                first.release();
            while (second.refCnt() > 0)
                second.release();
        }
    }

    @Test
    public void pathFailureReleasesTheFileBufferBeforeOpeningAStream() {
        AssertionError expected = new AssertionError("path");
        File file = new File("unused.bin") {
            @Override
            public Path toPath() {
                throw expected;
            }
        };
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        assertSame(expected, assertThrows(AssertionError.class, () -> ContentBody.file(file).prepare()));
        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    @Test
    public void typeProbeFailureReleasesTheAlreadySpilledFileBody() throws Exception {
        Path path = Files.createTempFile("nhttp-probe-body-", ".txt");
        Files.write(path, new byte[600000]);
        IllegalStateException expected = new IllegalStateException("probe path");
        File file = new File(path.toString()) {
            private int calls;

            @Override
            public Path toPath() {
                if (++calls == 2) {
                    throw expected;
                }
                return super.toPath();
            }
        };
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();

        try {
            assertSame(expected, assertThrows(IllegalStateException.class, () -> ContentBody.file(file).prepare()));
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        } finally {
            Files.delete(path);
        }
    }

    @Test
    public void missingFileDoesNotLeaveAnAllocatedBuffer() throws Exception {
        Path parent = Files.createTempDirectory("nhttp-missing-body-");
        try {
            assertPreparationFailure(ContentBody.file(parent.resolve("missing.bin").toFile()));
        } finally {
            Files.delete(parent);
        }
    }

    @Test
    public void fileReadFailureDoesNotLeaveAnAllocatedBuffer() throws Exception {
        Path directory = Files.createTempDirectory("nhttp-directory-body-");
        try {
            assertPreparationFailure(ContentBody.file(directory.toFile()));
        } finally {
            Files.delete(directory);
        }
    }

    @Test
    public void fileLengthComesFromPreparedBytesNotLaterFileMetadata() throws Exception {
        Path path = Files.createTempFile("nhttp-length-body-", ".txt");
        Files.writeString(path, "payload");
        File changedMetadata = new File(path.toString()) {
            @Override
            public long length() {
                return 999;
            }
        };
        PreparedBody prepared = null;
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();

        try {
            prepared = ContentBody.file(changedMetadata).prepare();
            assertEquals(Long.valueOf(7), prepared.contentLength());
            assertArrayEquals("payload".getBytes(StandardCharsets.UTF_8), ContentBodySupport.flatten(prepared.parts()));
        } finally {
            if (prepared != null) {
                prepared.parts().forEach(ByteBuf::release);
            }
            Files.delete(path);
        }

        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    @Test
    public void streamReadIoFailureReleasesEarlierParts() throws Exception {
        assertStreamFailure(new IOException("read"), new IOException("close"));
    }

    @Test
    public void streamReadRuntimeFailureReleasesEarlierParts() throws Exception {
        assertStreamFailure(new IllegalStateException("read"), null);
    }

    @Test
    public void streamReadErrorReleasesEarlierParts() throws Exception {
        assertStreamFailure(new AssertionError("read"), null);
    }

    @Test
    public void streamCloseIoFailureReleasesPreparedParts() throws Exception {
        assertStreamFailure(null, new IOException("close"));
    }

    @Test
    public void streamCloseRuntimeFailureReleasesPreparedParts() throws Exception {
        assertStreamFailure(null, new IllegalStateException("close"));
    }

    @Test
    public void streamCloseErrorReleasesPreparedParts() throws Exception {
        assertStreamFailure(null, new AssertionError("close"));
    }

    @Test
    public void successfulStreamClosesBeforeTransferringOrderedParts() throws Exception {
        for (Long length : new Long[] { null, 6L }) {
            FailingStream input = new FailingStream(null, null);
            ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
            long allocations = metric.totalActiveAllocations();
            long bytes = metric.totalActiveBytes();
            PreparedBody prepared = StreamBody.builder().inputStream(input).chunkSize(2).contentLength(length).build().prepare();

            try {
                assertEquals(1, input.closes);
                assertEquals(3, prepared.parts().size());
                assertEquals(length, prepared.contentLength());
                assertArrayEquals("abcdef".getBytes(StandardCharsets.US_ASCII), ContentBodySupport.flatten(prepared.parts()));
                for (ByteBuf part : prepared.parts())
                    assertEquals(1, part.refCnt());
            } finally {
                prepared.parts().forEach(ByteBuf::release);
            }

            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    @Test
    public void streamPartReaderBorrowsTheStreamEvenOnFailure() throws Exception {
        IOException failure = new IOException("read");
        FailingStream input = new FailingStream(failure, null);
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        assertSame(failure, assertThrows(IOException.class, () -> ContentBodySupport.readStreamParts(input, 2)));
        assertEquals(0, input.closes);
        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    private static void assertPreparationFailure(ContentBody body) {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        assertThrows(IOException.class, body::prepare);
        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    private static void assertStreamFailure(Throwable readFailure, Throwable closeFailure) throws Exception {
        FailingStream input = new FailingStream(readFailure, closeFailure);
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        ContentBody body = StreamBody.builder().inputStream(input).chunkSize(2).build();
        Throwable failure = assertThrows(Throwable.class, body::prepare);
        assertSame(readFailure == null ? closeFailure : readFailure, failure);
        if (readFailure != null && closeFailure != null) {
            assertArrayEquals(new Throwable[] { closeFailure }, failure.getSuppressed());
        }

        assertEquals(1, input.closes);
        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    private static final class FailingStream extends InputStream {
        private final ByteArrayInputStream source = new ByteArrayInputStream("abcdef".getBytes(StandardCharsets.US_ASCII));
        private final Throwable            readFailure;
        private final Throwable            closeFailure;
        private       int                  reads;
        private       int                  closes;

        private FailingStream(Throwable readFailure, Throwable closeFailure) {
            this.readFailure = readFailure;
            this.closeFailure = closeFailure;
        }

        @Override
        public int read(byte[] data, int offset, int length) throws IOException {
            if (reads++ == 0) {
                return 0;
            }

            if (source.available() == 0) {
                raise(readFailure);
            }
            return source.read(data, offset, length);
        }

        @Override
        public int read() throws IOException {
            if (source.available() == 0) {
                raise(readFailure);
            }
            return source.read();
        }

        @Override
        public void close() throws IOException {
            closes++;
            raise(closeFailure);
        }

        private static void raise(Throwable failure) throws IOException {
            if (failure instanceof IOException) {
                throw (IOException) failure;
            }
            if (failure instanceof RuntimeException) {
                throw (RuntimeException) failure;
            }
            if (failure instanceof Error) {
                throw (Error) failure;
            }
        }
    }
}
