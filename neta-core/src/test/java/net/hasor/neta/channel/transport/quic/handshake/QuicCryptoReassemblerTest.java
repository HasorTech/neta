/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import com.sun.management.ThreadMXBean;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.QuicFrameType;
import net.hasor.neta.channel.transport.quic.frame.QuicFrameException;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsAlertException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class QuicCryptoReassemblerTest {
    @Test
    public void rollingWindowAcceptsTheExactLimitAndReleasesCreditOnce() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        byte[] expected = new byte[4096];
        new Random(31).nextBytes(expected);
        buffer.append(4094, expected, 4094, 2);
        buffer.append(4094, expected, 4094, 1);
        assertNull(buffer.drainContiguous());
        assertEquals(QuicErrorCode.CRYPTO_BUFFER_EXCEEDED, assertThrows(QuicException.class, () -> buffer.append(4096, expected, 0, 1)).getErrorCode());
        buffer.append(0, expected, 0, 4094);
        assertArrayEquals(expected, buffer.drainContiguous());
        for (int window = 1; window <= 4; window++) {
            int offset = window * expected.length;
            buffer.append(offset - 2, new byte[] { 0, 0, expected[0] }, 0, 3);
            buffer.append(offset + 1, expected, 1, expected.length - 1);
            assertArrayEquals(expected, buffer.drainContiguous());
        }
    }

    @Test
    public void rollingBufferPreservesSparseBytesThroughWrapAndGrowth() throws Exception {
        byte[] source = new byte[11000];
        new Random(57).nextBytes(source);
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(8192);
        buffer.append(0, source, 0, 3000);
        assertArrayEquals(Arrays.copyOf(source, 3000), buffer.drainContiguous());
        buffer.append(4090, source, 4090, 40);
        buffer.append(7050, source, 7050, 40);
        buffer.append(10999, source, 10999, 1);
        buffer.append(3000, source, 3000, 8000);
        assertArrayEquals(Arrays.copyOfRange(source, 3000, 11000), buffer.drainContiguous());
        assertNull(buffer.drainContiguous());
    }

    @Test
    public void drainingExpandedWindowReleasesStorageWithoutResettingOffset() throws Exception {
        byte[] data = new byte[8192];
        new Random(21).nextBytes(data);
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(data.length);
        buffer.append(4096, data, 4096, 4096);
        buffer.append(0, data, 0, 4095);
        assertArrayEquals(Arrays.copyOf(data, 4095), buffer.drainContiguous());
        assertEquals(data.length, buffer.retainedCapacity());
        buffer.append(4095, data, 4095, 1);
        assertArrayEquals(Arrays.copyOfRange(data, 4095, data.length), buffer.drainContiguous());
        assertEquals(0, buffer.retainedCapacity());

        buffer.consumeContiguous();
        buffer.append(0, data, 0, data.length);
        assertNull(buffer.drainContiguous());
        buffer.append(data.length, data, 0, 1);
        assertArrayEquals(new byte[] { data[0] }, buffer.drainContiguous());
    }

    @Test
    public void unorderedDuplicatesProduceOnlyContiguousPrefix() throws Exception {
        byte[] source = new byte[8192];
        new Random(73).nextBytes(source);
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(8192);
        List<Integer> offsets = new ArrayList<>();

        for (int i = 0; i < source.length; i += 64)
            offsets.add(i);
        Collections.shuffle(offsets, new Random(37));
        boolean[] present = new boolean[source.length];
        int prefix = 0;

        for (int offset : offsets) {
            buffer.append(offset, source, offset, 64);
            buffer.append(offset, source, offset, 64);
            Arrays.fill(present, offset, offset + 64, true);
            while (prefix < present.length && present[prefix])
                prefix++;
            assertEquals(prefix, buffer.contiguousLength());
        }
        assertArrayEquals(source, buffer.copyPrefix(source.length));
    }

    @Test
    public void matchingOverlapExtendsThePrefix() throws Exception {
        byte[] source = new byte[] { 1, 2, 3, 4, 5, 6 };
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        buffer.append(2, source, 2, 4);
        buffer.append(0, source, 0, 4);
        assertArrayEquals(source, buffer.copyPrefix(6));
    }

    @Test
    public void conflictingOverlapDoesNotOverwriteAcceptedBytes() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        buffer.append(0, new byte[] { 1, 2 }, 0, 2);

        assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, assertThrows(QuicException.class, () -> buffer.append(0, new byte[] { 3, 4 }, 0, 2)).getErrorCode());
        assertArrayEquals(new byte[] { 1, 2 }, buffer.copyPrefix(2));
    }

    @Test
    public void offsetIsCheckedBeforeNarrowing() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        for (long offset : new long[] { 4096, Integer.MAX_VALUE, 1L << 32 }) {
            assertEquals(QuicErrorCode.CRYPTO_BUFFER_EXCEEDED, assertThrows(QuicException.class, () -> buffer.append(offset, new byte[1], 0, 1)).getErrorCode());
            assertEquals(0, buffer.contiguousLength());
        }
    }

    @Test
    public void offsetLengthCannotOverflowQuicRange() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        assertEquals(QuicErrorCode.FRAME_ENCODING_ERROR, assertThrows(QuicException.class, () -> buffer.append((1L << 62) - 1, new byte[1], 0, 1)).getErrorCode());
        assertEquals(0, buffer.contiguousLength());
    }

    @Test
    public void zeroLengthFragmentDoesNotFillGap() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        buffer.append((1L << 62) - 1, new byte[0], 0, 0);

        assertEquals(0, buffer.contiguousLength());
    }

    @Test
    public void finishClearsThePrefixAndIgnoresAlreadyDeliveredBytes() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(8192);
        buffer.append(0, new byte[8192], 0, 8192);
        buffer.finish();
        buffer.finish();

        assertTrue(buffer.isFinished());
        buffer.append(200, new byte[50], 0, 50);

        assertEquals(0, buffer.contiguousLength());
        assertThrows(IndexOutOfBoundsException.class, () -> buffer.byteAt(200));
    }

    @Test
    public void rejectedAndIgnoredFragmentsDoNotAllocateBackingStorage() {
        java.lang.management.ThreadMXBean runtime = ManagementFactory.getThreadMXBean();
        assumeTrue(runtime instanceof ThreadMXBean, "JDK does not expose per-thread allocation counters");
        ThreadMXBean allocations = (ThreadMXBean) runtime;
        assumeTrue(allocations.isThreadAllocatedMemorySupported() && allocations.isThreadAllocatedMemoryEnabled(), "Per-thread allocation counters are unavailable");

        byte[] data = new byte[1];
        measureAppends(allocations, data, 4096, 1, QuicErrorCode.CRYPTO_BUFFER_EXCEEDED);
        measureAppends(allocations, data, (1L << 62) - 1, 1, QuicErrorCode.FRAME_ENCODING_ERROR);
        measureAppends(allocations, data, (1L << 62) - 1, 0, 0);
    }

    @Test
    public void completedReassemblersReleaseBackingStorage(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("reassembler.log");
        String classpath = Path.of(StorageReleaseProcess.class.getProtectionDomain().getCodeSource().getLocation().toURI()) + File.pathSeparator + Path.of(QuicCryptoReassembler.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx32m", "-cp", classpath, StorageReleaseProcess.class.getName()).redirectErrorStream(true).redirectOutput(output.toFile()).start();

        try {
            assertTrue(child.waitFor(15, TimeUnit.SECONDS), "Storage release child JVM did not exit");
            assertEquals(0, child.exitValue(), Files.readString(output));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(3, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void newDataAfterCompletedLevelIsRejected() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        buffer.append(0, new byte[4], 0, 4);
        buffer.finish();
        assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, assertThrows(QuicException.class, () -> buffer.append(3, new byte[2], 0, 2)).getErrorCode());
    }

    @Test
    public void unexpectedCertificateIsRejectedOnceItsHeaderIsComplete() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        byte[] prefix = { 8, 0, 0, 0, 11, 0, 0, 0, 11, 0, 0, 16 };
        buffer.append(0, prefix, 0, prefix.length - 1);
        assertNull(QuicHandshakeCrypto.readFlight(buffer, 8, -13, 11, 15, 20));
        buffer.append(prefix.length - 1, prefix, prefix.length - 1, 1);
        QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> QuicHandshakeCrypto.readFlight(buffer, 8, -13, 11, 15, 20));
        assertEquals(10, QuicTlsAlertException.forHandshakeFailure(failure));
    }

    @Test
    public void laterDataCannotBeSilentlyDroppedAtLevelTransition() throws Exception {
        QuicCryptoReassembler buffer = new QuicCryptoReassembler(4096);
        buffer.append(0, new byte[4], 0, 4);
        buffer.append(10, new byte[1], 0, 1);
        QuicFrameException failure = assertThrows(QuicFrameException.class, () -> QuicHandshakeCrypto.readFlight(buffer, 0));
        assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, failure.getErrorCode());
        assertEquals(QuicFrameType.CRYPTO, failure.getTriggeringFrame());
    }

    private static void measureAppends(ThreadMXBean allocations, byte[] data, long offset, int length, long expectedError) {
        assertEquals(expectedError, appendError(new QuicCryptoReassembler(4096), offset, data, length));
        QuicCryptoReassembler[] buffers = new QuicCryptoReassembler[16];
        Arrays.setAll(buffers, i -> new QuicCryptoReassembler(4096));

        boolean expectedErrors = true;
        long before = allocations.getCurrentThreadAllocatedBytes();
        for (QuicCryptoReassembler buffer : buffers) {
            expectedErrors &= appendError(buffer, offset, data, length) == expectedError;
        }
        long allocated = allocations.getCurrentThreadAllocatedBytes() - before;

        assertTrue(expectedErrors, "Fragment handling returned an unexpected error code");
        // An exception is permitted. A 4096-byte backing array per fragment is not.
        assertTrue(allocated < 4096L * buffers.length, "Fragment handling allocated " + allocated + " bytes");
    }

    private static long appendError(QuicCryptoReassembler buffer, long offset, byte[] data, int length) {
        try {
            buffer.append(offset, data, 0, length);
            return 0;
        } catch (QuicException failure) {
            return failure.getErrorCode();
        }
    }

    public static class StorageReleaseProcess {
        public static void main(String[] args) throws Exception {
            byte[] fragment = new byte[1024 * 1024];
            QuicCryptoReassembler[] completed = new QuicCryptoReassembler[320];

            // Even retaining only one bit per byte for each completed level would exceed the 32 MiB heap.
            for (int i = 0; i < completed.length; i++) {
                QuicCryptoReassembler buffer = new QuicCryptoReassembler(fragment.length);
                buffer.append(0, fragment, 0, fragment.length);
                buffer.finish();
                buffer.append(0, fragment, 0, fragment.length);
                completed[i] = buffer;
            }
            Reference.reachabilityFence(completed);
        }
    }
}
