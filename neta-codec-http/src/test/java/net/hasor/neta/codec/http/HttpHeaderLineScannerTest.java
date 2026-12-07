/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpHeaderLineScannerTest {
    private static DefaultHttpHeaderEntry retainField(ByteBuf line, int nameOffset, int nameLength, int valueOffset, int valueLength) {
        return DefaultHttpHeaderEntry.materializeDecodedEntry(line.retain(), nameOffset, nameLength, valueOffset, valueLength, null, valueLength == 0 ? "" : null);
    }

    @Test
    public void foldedPagesSurviveByteSizedInputGrowthAndReset() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        String wire = "A: \u0080\u00ff\r\n \tfirst\r\nB: " + "b".repeat(180) + "\r\n\tlast\r\nC: end\r\n\r\n";

        for (boolean direct : new boolean[] { false, true }) {
            ProtoQueue<ByteBuf> src = new ProtoQueue<>(1);
            Http1LineScanner scanner = new Http1LineScanner();
            List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
            byte[] input = wire.getBytes(StandardCharsets.ISO_8859_1);

            try {
                for (int i = 0; i < input.length; i++) {
                    assertTrue(src.offerMessage(input(input, i, 1, direct)));
                    boolean complete = scanner.scanHeaderLines(src, null, input.length, true, false, (ctx, line, ns, nl, vs, vl) -> {
                        entries.add(retainField(line, ns, nl, vs, vl));
                    });
                    assertEquals(i == input.length - 1, complete);
                    assertFalse(src.hasMore(), "input slot was retained at " + i);
                }


                scanner.reset();

                assertEquals(3, entries.size());
                assertEquals("\u0080\u00ff first", entries.get(0).getValue());
                assertEquals("b".repeat(180) + " last", entries.get(1).getValue());
                assertEquals("end", entries.get(2).getValue());
            } finally {
                entries.forEach(DefaultHttpHeaderEntry::release);
                src.clearAndRelease();
                scanner.reset();
            }
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void foldWhitespaceWithoutLineEndCannotBypassWireBudget() {
        for (boolean direct : new boolean[] { false, true }) {
            ProtoQueue<ByteBuf> src = new ProtoQueue<>(1);
            Http1LineScanner scanner = new Http1LineScanner();
            String prefix = "X: v\r\n";
            int limit = 64;
            byte[] input = (prefix + " ".repeat(limit)).getBytes(StandardCharsets.US_ASCII);
            Http1LineScanner.HeaderLineConsumer<Void> consumer = (ctx, line, ns, nl, vs, vl) -> fail("unfinished folded field");

            try {
                for (int i = 0; i < limit; i++) {
                    assertTrue(src.offerMessage(input(input, i, 1, direct)));
                    assertFalse(scanner.scanHeaderLines(src, null, limit, true, false, consumer));
                    assertFalse(src.hasMore());
                }

                assertTrue(src.offerMessage(input(input, limit, 1, direct)));
                var scratchMetric = ByteBufUtils.POOLED_HEAP_ALLOCATOR.metric();
                long activeBeforeFailure = scratchMetric.totalActiveAllocations();
                var failure = assertThrows(HttpHeaderTooLargeException.class, () -> scanner.scanHeaderLines(src, null, limit, true, false, consumer));
                assertEquals(limit + 1, failure.actual());
                assertTrue(src.hasMore());
                assertEquals(activeBeforeFailure - 1, scratchMetric.totalActiveAllocations());
            } finally {
                src.clearAndRelease();
                scanner.reset();
            }
        }
    }

    @Test
    public void delimitersAtEveryWordAlignmentRespectOrderAndWhitespace() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();

        for (int nameLength = 1; nameLength <= 24; nameLength++) {
            for (int valueLength = 0; valueLength <= 24; valueLength++) {
                String name = "X".repeat(nameLength);
                String value = "v".repeat(valueLength) + ":;";
                String headers = name + ": \t" + value + " \t\r\nY: next\n\r\n";
                byte[] wire = ("skip" + headers + "body").getBytes(StandardCharsets.US_ASCII);

                for (boolean direct : new boolean[] { false, true }) {
                    for (ByteOrder order : new ByteOrder[] { ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN }) {
                        ByteBuf input;
                        if (direct) {
                            ByteBuffer buffer = ByteBuffer.allocateDirect(wire.length);
                            buffer.put(wire).flip();
                            input = ByteBuf.wrap(buffer).order(order).asReadOnly();
                        } else {
                            input = ByteBuf.wrap(wire).order(order);
                        }
                        input.skipReadableBytes(4);
                        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
                        Http1LineScanner scanner = new Http1LineScanner();
                        src.offerMessage(input);
                        int[] lines = { 0 };
                        try {
                            assertTrue(scanner.scanHeaderLines(src, null, headers.length(), false, false, (ctx, line, ns, nl, vs, vl) -> {
                                boolean first = lines[0]++ == 0;
                                assertEquals(first ? name : "Y", line.getString(ns, nl, StandardCharsets.US_ASCII));
                                assertEquals(first ? value : "next", line.getString(vs, vl, StandardCharsets.US_ASCII));
                            }));
                            assertEquals(2, lines[0]);
                            assertEquals("body", input.getString(0, 4, StandardCharsets.US_ASCII));
                        } finally {
                            src.clearAndRelease();
                            scanner.reset();
                        }
                    }
                }
            }
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void colonInFollowingLineCannotRepairMalformedCurrentLine() {
        for (int length = 1; length <= 24; length++) {
            for (String invalid : new String[] { "X".repeat(length), " ".repeat(length) + ": value" }) {
                ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
                Http1LineScanner scanner = new Http1LineScanner();
                ByteBuf input = ByteBuf.wrap((invalid + "\nY: next\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                src.offerMessage(input);
                try {
                    try {
                        scanner.scanHeaderLines(src, null, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                            fail("Malformed header was emitted");
                        });
                        fail("Expected invalid header");
                    } catch (HttpBadRequestException expected) {
                        assertEquals(0, input.readerIndex());
                    }
                } finally {
                    src.clearAndRelease();
                    scanner.reset();
                }
            }
        }
    }

    @Test
    public void multiplePartialLinesRemainIndependentAfterGrowthAndReset() {
        long activeCount = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long activeBytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        List<DefaultHttpHeaderEntry> entries = new ArrayList<>();

        try {
            String longValue = "v".repeat(180);
            for (String chunk : new String[] { "X-One: fir", "st\r\nX-Two: sec", "ond\r\nX-Long: " + longValue.substring(0, 30), longValue.substring(30) + "\r", "\n\r\n" }) {
                src.offerMessage(ByteBuf.wrap(chunk.getBytes(StandardCharsets.US_ASCII)));
                scanner.scanHeaderLines(src, null, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                    entries.add(retainField(line, ns, nl, vs, vl));
                });
            }
            scanner.reset();
            src.clearAndRelease();

            assertEquals(3, entries.size());
            assertEquals("X-One", entries.get(0).getName());
            assertEquals("first", entries.get(0).getValue());
            assertEquals("X-Two", entries.get(1).getName());
            assertEquals("second", entries.get(1).getValue());
            assertEquals("X-Long", entries.get(2).getName());
            assertEquals(longValue, entries.get(2).getValue());
        } finally {
            entries.forEach(DefaultHttpHeaderEntry::release);
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(activeCount, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(activeBytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void rejectingCompleteLinesPreservesQueuedBodyAndExternalReference() {
        ByteBuf input = ByteBuf.wrap("X-One: first\r\nX-Two: second\r\n\r\nbody".getBytes(StandardCharsets.US_ASCII));
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();

        try {
            src.offerMessage(input.retain());
            int[] lines = { 0 };
            assertTrue(scanner.scanHeaderLines(src, null, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                lines[0]++;
                assertFalse(line.isFree());
            }));
            assertEquals(2, lines[0]);
            assertSame(input, src.peekMessage());
            assertEquals("body", input.getString(0, 4, StandardCharsets.US_ASCII));
            assertEquals(2, input.refCnt());
            src.clearAndRelease();
            assertEquals(1, input.refCnt());
        } finally {
            src.clearAndRelease();
            scanner.reset();
            input.release();
        }
    }

    @Test
    public void sharedChunkKeepsIndependentHeaderLifetimes() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
        ByteBuf[] shared = new ByteBuf[1];

        try {
            ByteBuf input = ByteBuf.wrap("skipX-One: first\r\nX-Two: second\r\nX-Empty:\r\n\r\nbody".getBytes(StandardCharsets.US_ASCII));
            input.skipReadableBytes(4);
            src.offerMessage(input);

            assertTrue(scanner.scanHeaderLines(src, null, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                if (shared[0] == null) {
                    shared[0] = line;
                } else {
                    assertSame(shared[0], line);
                }
                entries.add(retainField(line, ns, nl, vs, vl));
            }));
            assertEquals("body", src.peekMessage().getString(0, 4, StandardCharsets.US_ASCII));
            src.clearAndRelease();
            scanner.reset();
            assertEquals(3, entries.size());
            DefaultHttpHeaderEntry second = entries.get(1).retain();
            try {
                assertEquals("X-One", entries.get(0).getName());
                assertEquals("first", entries.get(0).getValue());
                entries.forEach(DefaultHttpHeaderEntry::release);
                entries.clear();

                assertEquals("X-Two", second.getName());
                assertEquals("second", second.getValue());
            } finally {
                second.release();
            }
        } finally {
            entries.forEach(DefaultHttpHeaderEntry::release);
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void consumerFailureReleasesOnlyItsSharedChunkReference() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        List<DefaultHttpHeaderEntry> entries = new ArrayList<>();

        try {
            src.offerMessage(ByteBuf.wrap("X-One: first\r\nX-Two: second\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));
            try {
                scanner.scanHeaderLines(src, null, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                    if (!entries.isEmpty()) {
                        throw new IllegalArgumentException("consumer failure");
                    }
                    entries.add(retainField(line, ns, nl, vs, vl));
                });
                fail("Expected consumer failure");
            } catch (IllegalArgumentException expected) {
                assertEquals("consumer failure", expected.getMessage());
            }

            src.clearAndRelease();
            scanner.reset();

            assertEquals("X-One", entries.get(0).getName());
            assertEquals("first", entries.get(0).getValue());
        } finally {
            entries.forEach(DefaultHttpHeaderEntry::release);
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void retainsHeadersAtEveryPacketBoundary() {
        String value = "v".repeat(180);
        byte[] headers = ("X-Long: " + value + "\r\nX-Empty:\r\n\r\n").getBytes(StandardCharsets.US_ASCII);

        for (boolean direct : new boolean[] { false, true }) {
            for (int split = 1; split < headers.length; split++) {
                long activeCount = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                long activeBytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
                ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
                Http1LineScanner scanner = new Http1LineScanner();
                List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
                Http1LineScanner.HeaderLineConsumer<Void> consumer = (decodeState, line, ns, nl, vs, vl) -> {
                    entries.add(retainField(line, ns, nl, vs, vl));
                };

                try {
                    assertTrue(src.offerMessage(input(headers, 0, split, direct)));
                    assertFalse(scanner.scanHeaderLines(src, null, 512, false, false, consumer));
                    assertTrue(src.offerMessage(input(headers, split, headers.length - split, direct)));
                    assertTrue(src.offerMessage(ByteBuf.wrap(new byte[] { 1, 2, 3 })));
                    assertTrue(scanner.scanHeaderLines(src, null, 512, false, false, consumer));
                    assertEquals(1, src.queueSize());
                    assertEquals(3, src.peekMessage().readableBytes());
                    src.clearAndRelease();
                    scanner.reset();

                    assertEquals(2, entries.size());
                    assertEquals("X-Long", entries.get(0).getName());
                    assertEquals(value, entries.get(0).getValue());
                    assertEquals("X-Empty", entries.get(1).getName());
                    assertEquals("", entries.get(1).getValue());
                } finally {
                    entries.forEach(DefaultHttpHeaderEntry::release);
                    src.clearAndRelease();
                    scanner.reset();
                }

                assertEquals(activeCount, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                assertEquals(activeBytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
            }
        }
    }

    @Test
    public void growsPartialLineAndReleasesItOnAbort() {
        long activeCount = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long activeBytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();

        try {
            byte[] partial = ("X-Long: " + "v".repeat(180)).getBytes(StandardCharsets.US_ASCII);
            for (byte value : partial) {
                src.offerMessage(ByteBuf.wrap(new byte[] { value }));
                assertFalse(scanner.scanHeaderLines(src, null, 512, false, false, (decodeState, line, ns, nl, vs, vl) -> {
                    fail("Incomplete header must not be emitted");
                }));
            }
        } finally {
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(activeCount, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(activeBytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void acceptsPartialLineWithMaximumConfiguredLimit() {
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        var scratchMetric = ByteBufUtils.POOLED_HEAP_ALLOCATOR.metric();
        long activeCount = scratchMetric.totalActiveAllocations();
        long activeBytes = scratchMetric.totalActiveBytes();

        try {
            src.offerMessage(ByteBuf.wrap("X-Test: va".getBytes(StandardCharsets.US_ASCII)));
            assertFalse(scanner.scanHeaderLines(src, null, Integer.MAX_VALUE, false, false, (ctx, line, ns, nl, vs, vl) -> {
                fail("Incomplete line");
            }));
            src.offerMessage(ByteBuf.wrap("lue\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));
            assertTrue(scanner.scanHeaderLines(src, null, Integer.MAX_VALUE, false, false, (ctx, line, ns, nl, vs, vl) -> {
                assertEquals("X-Test", line.getString(ns, nl, StandardCharsets.US_ASCII));
                assertEquals("value", line.getString(vs, vl, StandardCharsets.US_ASCII));
            }));
        } finally {
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(activeCount, scratchMetric.totalActiveAllocations());
        assertEquals(activeBytes, scratchMetric.totalActiveBytes());
    }

    @Test
    public void partialLinesSharePagesAndKeepPublishedRangesAcrossGrowthAndReuse() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        var scratchMetric = ByteBufUtils.POOLED_HEAP_ALLOCATOR.metric();
        long scratchCount = scratchMetric.totalActiveAllocations();
        long scratchBytes = scratchMetric.totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
        List<ByteBuf> pages = new ArrayList<>();
        List<Integer> offsets = new ArrayList<>();
        Http1LineScanner.HeaderLineConsumer<Void> consumer = (ctx, line, ns, nl, vs, vl) -> {
            assertFalse(line.isFree());
            assertEquals(0, line.readerIndex());
            pages.add(line);
            offsets.add(ns);
            entries.add(retainField(line, ns, nl, vs, vl));
        };

        try {
            String[] chunks = { "A: one", "\r\nB: t", "wo\r\nC: " + "x".repeat(180), "\r\n\r\nbody" };
            for (int i = 0; i < chunks.length; i++) {
                src.offerMessage(ByteBuf.wrap(chunks[i].getBytes(StandardCharsets.US_ASCII)));
                assertEquals(i == chunks.length - 1, scanner.scanHeaderLines(src, null, 512, false, false, consumer));
                assertEquals(i, entries.size());
                if (i == 0) {
                    assertEquals(scratchCount + 1, scratchMetric.totalActiveAllocations());
                    assertEquals(scratchBytes + 128, scratchMetric.totalActiveBytes());
                }
            }

            assertSame(pages.get(0), pages.get(1));
            assertNotSame(pages.get(1), pages.get(2));
            assertTrue(offsets.get(1) > offsets.get(0));
            assertEquals(2, pages.get(0).refCnt());
            assertEquals(1, pages.get(2).refCnt());
            assertEquals("body", src.peekMessage().getString(0, 4, StandardCharsets.US_ASCII));
            src.clearAndRelease();
            scanner.reset();

            src.offerMessage(ByteBuf.wrap("Next: rep".getBytes(StandardCharsets.US_ASCII)));
            assertFalse(scanner.scanHeaderLines(src, null, 512, false, false, consumer));
            src.offerMessage(ByteBuf.wrap("lacement\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));
            assertTrue(scanner.scanHeaderLines(src, null, 512, false, false, consumer));

            scanner.reset();

            assertEquals(4, entries.size());
            assertEquals("A", entries.get(0).getName());
            assertEquals("one", entries.get(0).getValue());
            assertEquals("B", entries.get(1).getName());
            assertEquals("two", entries.get(1).getValue());
            assertEquals("C", entries.get(2).getName());
            assertEquals("x".repeat(180), entries.get(2).getValue());
            assertEquals("replacement", entries.get(3).getValue());
        } finally {
            entries.forEach(DefaultHttpHeaderEntry::release);
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
        assertEquals(scratchCount, scratchMetric.totalActiveAllocations());
        assertEquals(scratchBytes, scratchMetric.totalActiveBytes());
    }

    @Test
    public void partialPageConsumerFailureDropsOnlyScannerOwnership() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
        IllegalArgumentException failure = new IllegalArgumentException("consumer failure");
        ByteBuf[] pages = new ByteBuf[2];
        Http1LineScanner.HeaderLineConsumer<Void> consumer = (ctx, line, ns, nl, vs, vl) -> {
            pages[entries.size()] = line;
            entries.add(retainField(line, ns, nl, vs, vl));
            if (entries.size() == 2) {
                throw failure;
            }
        };

        try {
            for (String chunk : new String[] { "A: one", "\r\nB: t" }) {
                src.offerMessage(ByteBuf.wrap(chunk.getBytes(StandardCharsets.US_ASCII)));
                assertFalse(scanner.scanHeaderLines(src, null, 512, false, false, consumer));
            }
            ByteBuf page = pages[0];
            assertEquals(2, page.refCnt());
            src.offerMessage(ByteBuf.wrap("wo\r\nbody".getBytes(StandardCharsets.US_ASCII)));

            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> scanner.scanHeaderLines(src, null, 512, false, false, consumer)));
            assertSame(page, pages[1]);
            assertEquals(2, page.refCnt());
            assertEquals("wo\r\nbody", src.peekMessage().getString(0, src.peekMessage().readableBytes(), StandardCharsets.US_ASCII));

            scanner.reset();

            assertEquals("one", entries.get(0).getValue());
            assertEquals("two", entries.get(1).getValue());
        } finally {
            entries.forEach(DefaultHttpHeaderEntry::release);
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void partialPageConsumerFailureBeforeRetainReleasesTheOnlyOwner() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        ByteBuf[] borrowed = new ByteBuf[1];
        IllegalArgumentException failure = new IllegalArgumentException("consumer failure before retain");
        Http1LineScanner.HeaderLineConsumer<Void> consumer = (ctx, line, ns, nl, vs, vl) -> {
            borrowed[0] = line;
            assertEquals(1, line.refCnt());
            throw failure;
        };

        try {
            src.offerMessage(ByteBuf.wrap("A: va".getBytes(StandardCharsets.US_ASCII)));
            assertFalse(scanner.scanHeaderLines(src, null, 512, false, false, consumer));
            src.offerMessage(ByteBuf.wrap("lue\r\nbody".getBytes(StandardCharsets.US_ASCII)));

            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> scanner.scanHeaderLines(src, null, 512, false, false, consumer)));
            assertNotNull(borrowed[0]);
            assertTrue(borrowed[0].isFree());
            assertEquals("lue\r\nbody", src.peekMessage().getString(0, src.peekMessage().readableBytes(), StandardCharsets.US_ASCII));

            scanner.reset();
        } finally {
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void partialPageDoesNotBorrowColonFromAPreviousOrFollowingLine() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
        Http1LineScanner scanner = new Http1LineScanner();
        List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
        Http1LineScanner.HeaderLineConsumer<Void> consumer = (ctx, line, ns, nl, vs, vl) -> entries.add(retainField(line, ns, nl, vs, vl));

        try {
            for (String chunk : new String[] { "A: one", "\r\nNo-Co" }) {
                src.offerMessage(ByteBuf.wrap(chunk.getBytes(StandardCharsets.US_ASCII)));
                assertFalse(scanner.scanHeaderLines(src, null, 512, false, false, consumer));
            }
            src.offerMessage(ByteBuf.wrap("lon\r\nC: next\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));

            assertThrows(HttpBadRequestException.class, () -> scanner.scanHeaderLines(src, null, 512, false, false, consumer));
            assertEquals(1, entries.size());
            assertEquals(0, src.peekMessage().readerIndex());
            assertEquals("one", entries.get(0).getValue());
        } finally {
            entries.forEach(DefaultHttpHeaderEntry::release);
            src.clearAndRelease();
            scanner.reset();
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void partialPageRolloverPreservesSplitCrLfAndLimitFailureBoundary() {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        String fields = "A: " + "a".repeat(60) + "\r\nB: " + "b".repeat(60) + "\r\n";

        for (boolean direct : new boolean[] { false, true }) {
            for (String terminator : new String[] { "\n", "\r\n" }) {
                for (boolean overLimit : new boolean[] { false, true }) {
                    ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
                    Http1LineScanner scanner = new Http1LineScanner();
                    List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
                    int max = fields.length() + terminator.length() - (overLimit ? 1 : 0);
                    Http1LineScanner.HeaderLineConsumer<Void> consumer = (ctx, line, ns, nl, vs, vl) -> entries.add(retainField(line, ns, nl, vs, vl));

                    try {
                        byte[] wire = fields.getBytes(StandardCharsets.US_ASCII);
                        for (int i = 0; i < wire.length; i++) {
                            src.offerMessage(input(wire, i, 1, direct));
                            assertFalse(scanner.scanHeaderLines(src, null, max, false, false, consumer));
                        }

                        assertEquals(2, entries.size());
                        byte[] ending = (terminator + "body").getBytes(StandardCharsets.US_ASCII);
                        src.offerMessage(input(ending, 0, ending.length, direct));
                        if (overLimit) {
                            var failure = assertThrows(HttpHeaderTooLargeException.class, () -> scanner.scanHeaderLines(src, null, max, false, false, consumer));
                            assertEquals(fields.length() + terminator.length(), failure.actual());
                        } else {
                            assertTrue(scanner.scanHeaderLines(src, null, max, false, false, consumer));
                        }

                        assertEquals((overLimit ? terminator : "") + "body", src.peekMessage().getString(0, src.peekMessage().readableBytes(), StandardCharsets.US_ASCII));

                        scanner.reset();

                        assertEquals("a".repeat(60), entries.get(0).getValue());
                        assertEquals("b".repeat(60), entries.get(1).getValue());
                    } finally {
                        entries.forEach(DefaultHttpHeaderEntry::release);
                        src.clearAndRelease();
                        scanner.reset();
                    }
                }
            }
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    private static ByteBuf input(byte[] bytes, int offset, int length, boolean direct) {
        ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(length) : ByteBuffer.allocate(length);
        buffer.put(bytes, offset, length).flip();
        return ByteBuf.wrap(buffer).asReadOnly();
    }

    @Test
    public void completeTerminatorsPreserveFollowingBytesAndOwnership() {
        for (String lineEnd : new String[] { "\n", "\r\n" }) {
            for (String terminator : new String[] { "\n", "\r\n" }) {
                for (String following : new String[] { "", "body", "X-Next: next\r\n\r\n" }) {
                    for (int storage = 0; storage < 3; storage++) {
                        for (boolean accept : new boolean[] { false, true }) {
                            long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                            long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
                            String headers = "X: value" + lineEnd + terminator;
                            byte[] wire = ("skip" + headers + following).getBytes(StandardCharsets.US_ASCII);
                            ByteBuf input = storage == 0 ? ByteBuf.wrap(wire) : input(wire, 0, wire.length, storage == 2);
                            ByteBuf next = ByteBuf.wrap(new byte[] { 42 });
                            ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
                            Http1LineScanner scanner = new Http1LineScanner();
                            List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
                            input.skipReadableBytes(4);
                            src.offerMessage(input);
                            src.offerMessage(next);
                            try {
                                int[] calls = { 0 };
                                assertTrue(scanner.scanHeaderLines(src, null, headers.length(), false, false, (ctx, line, ns, nl, vs, vl) -> {
                                    calls[0]++;
                                    assertEquals("X", line.getString(ns, nl, StandardCharsets.US_ASCII));
                                    assertEquals("value", line.getString(vs, vl, StandardCharsets.US_ASCII));
                                    if (accept) {
                                        entries.add(retainField(line, ns, nl, vs, vl));
                                    }
                                }));
                                assertEquals(1, calls[0]);
                                if (StringUtils.isEmpty(following)) {
                                    assertSame(next, src.peekMessage());
                                    assertEquals(1, src.queueSize());
                                } else {
                                    assertSame(input, src.peekMessage());
                                    assertEquals(2, src.queueSize());
                                    assertEquals(following, input.getString(0, input.readableBytes(), StandardCharsets.US_ASCII));
                                }
                                src.clearAndRelease();
                                scanner.reset();
                                if (accept) {
                                    assertEquals("X", entries.get(0).getName());
                                    assertEquals("value", entries.get(0).getValue());
                                }
                            } finally {
                                entries.forEach(DefaultHttpHeaderEntry::release);
                                src.clearAndRelease();
                                scanner.reset();
                            }

                            assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                            assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
                        }
                    }
                }
            }
        }
    }

    @Test
    public void overLimitTerminatorIsCountedButNotConsumed() {
        for (String lineEnd : new String[] { "\n", "\r\n" }) {
            for (String terminator : new String[] { "\n", "\r\n" }) {
                for (int storage = 0; storage < 3; storage++) {
                    long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                    long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
                    String headers = "X: value" + lineEnd + terminator;
                    byte[] wire = (headers + "body").getBytes(StandardCharsets.US_ASCII);
                    ByteBuf input = storage == 0 ? ByteBuf.wrap(wire) : input(wire, 0, wire.length, storage == 2);
                    ProtoQueue<ByteBuf> src = new ProtoQueue<>(8);
                    Http1LineScanner scanner = new Http1LineScanner();
                    List<DefaultHttpHeaderEntry> entries = new ArrayList<>();
                    src.offerMessage(input);
                    try {
                        try {
                            scanner.scanHeaderLines(src, null, headers.length() - 1, false, false, (ctx, line, ns, nl, vs, vl) -> {
                                entries.add(retainField(line, ns, nl, vs, vl));
                            });
                            fail("Expected header size limit failure");
                        } catch (HttpHeaderTooLargeException expected) {
                            assertEquals(headers.length(), expected.actual());
                        }

                        assertEquals(1, entries.size());
                        assertSame(input, src.peekMessage());
                        assertEquals(terminator + "body", input.getString(0, input.readableBytes(), StandardCharsets.US_ASCII));
                        src.clearAndRelease();
                        scanner.reset();

                        assertEquals("X", entries.get(0).getName());
                        assertEquals("value", entries.get(0).getValue());
                    } finally {
                        entries.forEach(DefaultHttpHeaderEntry::release);
                        src.clearAndRelease();
                        scanner.reset();
                    }

                    assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                    assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
                }
            }
        }
    }
}
