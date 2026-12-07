/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class TcpIoBufferTest {
    private final AtomicInteger releases = new AtomicInteger();

    @Test
    public void closeIdleBufferIsIdempotentAndRejectsNewUsers() {
        TcpIoBuffer buffer = buffer();

        buffer.close();
        buffer.close();

        assertEquals(1, this.releases.get());
        assertNull(buffer.buffer);
        assertFalse(buffer.acquire());
        assertEquals(0, buffer.beginIo());
        assertFalse(buffer.completeIo());
    }

    @Test
    public void closeWaitsForCopyAndNativeCallback() {
        TcpIoBuffer buffer = buffer();
        ByteBuffer storage = buffer.buffer;
        assertTrue(buffer.acquire());
        assertTrue(buffer.beginIo() != 0);

        buffer.close();

        assertEquals(0, this.releases.get());
        assertSame(storage, buffer.buffer);
        buffer.release();

        assertSame(storage, buffer.buffer);

        assertTrue(buffer.completeIo());
        assertSame(storage, buffer.buffer);
        buffer.release();

        assertEquals(1, this.releases.get());
        assertNull(buffer.buffer);
    }

    @Test
    public void reentrantCloseInsideCallbackWaitsForCallbackExit() {
        TcpIoBuffer buffer = buffer();
        buffer.beginIo();
        assertTrue(buffer.completeIo());
        buffer.close();

        assertNotNull(buffer.buffer);
        assertEquals(0, buffer.beginIo());
        buffer.release();
        assertNull(buffer.buffer);
    }

    @Test
    public void abortedInitiationReleasesOnlyItsOwnOperation() {
        TcpIoBuffer buffer = buffer();
        long first = buffer.beginIo();
        assertTrue(buffer.completeIo());
        long second = buffer.beginIo();
        buffer.close();
        assertFalse(buffer.abortIo(first));
        buffer.release();

        assertNotNull(buffer.buffer);
        assertTrue(buffer.abortIo(second));
        assertNull(buffer.buffer);
        assertFalse(buffer.abortIo(second));
    }

    @Test
    public void rejectsOverlappingNativeOperations() {
        TcpIoBuffer buffer = buffer();
        long operation = buffer.beginIo();

        try {
            buffer.beginIo();
            fail("overlapping native operation");
        } catch (IllegalStateException expected) {
            assertTrue(buffer.abortIo(operation));
        } finally {
            buffer.close();
        }
        assertNull(buffer.buffer);
    }

    @Test
    public void rejectsUnbalancedCallbackRelease() {
        TcpIoBuffer buffer = buffer();
        try {
            buffer.release();
            fail("unbalanced hold");
        } catch (IllegalStateException expected) {
            assertNotNull(buffer.buffer);
        } finally {
            buffer.close();
        }
    }

    private TcpIoBuffer buffer() {
        return new TcpIoBuffer(ByteBuffer.allocateDirect(1024), this.releases::incrementAndGet);
    }
}
