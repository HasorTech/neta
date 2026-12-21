/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf.view;
import java.io.IOException;
import java.nio.ByteOrder;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAdapter;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ByteBufLastTest {
    @Test
    void emptyEndMarkerIsReusableAndDistinctFromOrdinaryEmptyInput() {
        assertFalse(ByteBuf.EMPTY.isLast());
        assertSame(ByteBuf.LAST, ByteBuf.last(ByteBuf.EMPTY));
        assertSame(ByteBuf.LAST, ByteBuf.last(ByteBuf.LAST));
        assertEquals(0, ByteBuf.LAST.readableBytes());
        assertFalse(ByteBuf.LAST.release());
        assertEquals(1, ByteBuf.LAST.refCnt());
        assertTrue(ByteBuf.LAST.isLast());
    }

    @Test
    void markingContentTransfersOneReferenceAndSharesTheReadIndex() {
        ByteBuf content = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf last = ByteBuf.last(content);
        try {
            assertSame(last, ByteBuf.last(last));
            assertTrue(last.isLast());
            assertFalse(content.isLast());
            assertEquals(1, content.refCnt());
            assertEquals(1, last.readByte());
            assertEquals(1, content.readableBytes());
        } finally {
            last.release();
        }
        assertEquals(0, content.refCnt());
    }

    @Test
    void emptyOwnedBufferIsStillReleasedThroughTheMarker() {
        ByteBuf content = ByteBuf.wrap(new byte[0]);
        ByteBuf last = ByteBuf.last(content);
        try {
            assertTrue(last.isLast());
            assertEquals(0, last.readableBytes());
        } finally {
            last.release();
        }
        assertEquals(0, content.refCnt());
    }

    @Test
    void chainedOperationsAndViewsPreserveTheBoundary() throws IOException {
        try (ByteBuf last = ByteBuf.last(ByteBuf.wrap(new byte[] { 1, 2 }))) {
            assertSame(last, last.order(ByteOrder.LITTLE_ENDIAN).skipReadableBytes(1).markReader());
            assertSame(last, last.resetReader().markWriter().resetWriter().skipWritableBytes(0).flush());
            ByteBuf view = new ByteBufAdapter(last).asReadOnly();
            assertTrue(view.isLast());
            assertEquals(2, view.readByte());
            assertTrue(view.isLast());
        }
    }
}
