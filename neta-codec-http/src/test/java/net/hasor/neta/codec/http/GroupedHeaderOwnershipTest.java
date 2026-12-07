/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.ref.WeakReference;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import com.sun.management.ThreadMXBean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

public class GroupedHeaderOwnershipTest {
    private static ByteBuf input(String value, int kind) {
        byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
        if (kind == 0) {
            return ByteBuf.wrap(bytes);
        }

        ByteBuffer buffer = kind == 1 ? ByteBuffer.allocate(bytes.length) : ByteBuffer.allocateDirect(bytes.length);
        buffer.put(bytes).flip();
        return ByteBuf.wrap(buffer).asReadOnly();
    }

    @Test
    public void recyclerChargesRowAndSourceCapacity(@TempDir Path directory) throws Exception {
        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        Path log = directory.resolve("header-recycler.log");
        Set<String> entries = new LinkedHashSet<>();
        for (ClassLoader loader = GroupedHeaderOwnershipTest.class.getClassLoader(); loader != null; loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urls) {
                for (URL url : urls.getURLs()) {
                    entries.add(Path.of(url.toURI()).toString());
                }
            }
        }
        entries.addAll(Arrays.asList(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))));
        Process child = new ProcessBuilder(java.toString(), "-ea", "-cp", String.join(File.pathSeparator, entries), GroupedHeaderOwnershipTest.class.getName()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "header recycler probe timed out");
            assertEquals(0, child.exitValue(), Files.readString(log));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    public static void main(String[] args) {
        // Use a fresh JVM so the shared recycler's admission budget is empty.
        java.lang.management.ThreadMXBean runtime = ManagementFactory.getThreadMXBean();
        ThreadMXBean allocations = runtime instanceof ThreadMXBean tracked && tracked.isThreadAllocatedMemoryEnabled() ? tracked : null;
        HeaderEntryStore store = new HeaderEntryStore();
        List<ByteBuf> sources = new ArrayList<>();

        try {
            // This row capacity fits the shared budget until distinct source arrays grow.
            store.ensureAppendCapacity(6500);
            store.release();
            long reused = reserveRows(store, 6500, allocations);
            if (allocations != null) {
                assertTrue(reused < 8 * 1024, "row capacity below the budget was discarded: " + reused);
            }

            for (int i = 0; i < 257; i++) {
                ByteBuf source = input("Name:42", 0);
                sources.add(source);
                store.addDecoded(source, 0, 4, 5, 2);
                assertEquals(2, source.refCnt());
            }
            store.release();
            for (ByteBuf source : sources) {
                assertEquals(1, source.refCnt());
            }
            long discarded = reserveRows(store, 6500, allocations);
            if (allocations != null) {
                assertTrue(discarded > 100 * 1024, "source capacity was omitted from the budget: " + discarded);
            }

            store.ensureAppendCapacity(8192);
            store.release();
            long oversized = reserveRows(store, 8192, allocations);
            if (allocations != null) {
                assertTrue(oversized > 100 * 1024, "oversized row arrays were retained: " + oversized);
            }
        } finally {
            store.release();
            sources.forEach(ByteBuf::release);
        }
    }

    private static long reserveRows(HeaderEntryStore store, int rows, ThreadMXBean allocations) {
        long before = allocations == null ? 0 : allocations.getCurrentThreadAllocatedBytes();
        store.ensureAppendCapacity(rows);
        return allocations == null ? 0 : allocations.getCurrentThreadAllocatedBytes() - before;
    }

    @Test
    public void oneReferencePerSourceRegardlessOfFieldCount() {
        for (int kind = 0; kind < 3; kind++) {
            for (int count : new int[] { 1, 4, 64, 65, 129 }) {
                ByteBuf source = input("Name:42", kind);
                DefaultHttpHeaders headers = new DefaultHttpHeaders();

                try {
                    for (int i = 0; i < count; i++)
                        headers.addDecodedHeader(source, 0, 4, 5, 2);

                    assertEquals(2, source.refCnt());
                    assertEquals(count, headers.getValues("name").size());
                    assertEquals(2, source.refCnt());
                    assertEquals(1, headers.headerNames().size());
                    assertEquals(1, source.refCnt());

                    headers.release();
                    assertEquals(1, source.refCnt());
                } finally {
                    headers.release();
                    source.release();
                }
            }
        }
    }

    @Test
    public void extractedEntrySurvivesContainerReleaseAndReuse() {
        ByteBuf source = input("Name:42", 2);
        HeaderEntryStore headersStore = new HeaderEntryStore(8);
        DefaultHttpHeaders headers = new DefaultHttpHeaders(headersStore);
        DefaultHttpHeaderEntry retained = null;

        try {
            for (int i = 0; i < 4; i++)
                headers.addDecodedHeader(source, 0, 4, 5, 2);
            retained = headersStore.get(0).retain();
            assertEquals(3, source.refCnt());

            headers.release();
            assertEquals(2, source.refCnt());
            headers.addHeader("Other", "value");

            assertEquals("42", retained.getValue());
            assertEquals("Name", retained.getName());
            assertEquals(1, source.refCnt());
        } finally {
            headers.release();
            if (retained != null) {
                retained.release();
            }
            source.release();
        }
    }

    @Test
    public void emptiedPrimaryDoesNotDuplicateExistingSecondaryOwnership() {
        ByteBuf first = input("First:1", 0);
        ByteBuf second = input("Other:2", 0);
        DefaultHttpHeaders headers = new DefaultHttpHeaders();

        try {
            headers.addDecodedHeader(first, 0, 5, 6, 1);
            headers.addDecodedHeader(second, 0, 5, 6, 1);
            headers.headerNames();

            assertEquals("1", headers.getString("first"));
            assertEquals(1, first.refCnt());
            assertEquals(2, second.refCnt());
            headers.addDecodedHeader(second, 0, 5, 6, 1);
            assertEquals(2, second.refCnt());
            headers.headerNames();

            assertEquals(List.of("2", "2"), headers.getValues("Other"));
            assertEquals(1, second.refCnt());
        } finally {
            headers.release();
            assertEquals(1, first.refCnt());
            assertEquals(1, second.refCnt());

            first.release();
            second.release();
        }
    }

    @Test
    public void transferIntoEmptyContainerMovesMetadataAndOwnership() {
        byte[] bytes = "Name:42".getBytes(StandardCharsets.US_ASCII);
        ByteBuf source = ByteBuf.wrap(bytes);
        DefaultHttpHeaders original = new DefaultHttpHeaders();
        DefaultHttpHeaders target = new DefaultHttpHeaders();

        try {
            for (int i = 0; i < 4; i++)
                original.addDecodedHeader(source, 0, 4, 5, 2);
            target.appendOrTransferHeaders(original);

            assertEquals(0, original.headerSize());
            assertEquals(2, source.refCnt());

            original.release();

            assertEquals(2, source.refCnt());
            bytes[0] = 'G';
            assertEquals(List.of("42", "42", "42", "42"), target.getValues("Game"));

            target.release();
            assertEquals(1, source.refCnt());
        } finally {
            original.release();
            target.release();
            source.release();
        }
    }

    @Test
    public void mergingContainersCoalescesSharedSourcesAndPreservesCopies() {
        List<ByteBuf> sources = new ArrayList<>();
        DefaultHttpHeaders original = new DefaultHttpHeaders();
        DefaultHttpHeaders target = new DefaultHttpHeaders();
        DefaultHttpHeaders copy = new DefaultHttpHeaders();

        try {
            for (int i = 0; i < 9; i++) {
                ByteBuf source = input("Name:" + i, i % 3);
                sources.add(source);
                original.addDecodedHeader(source, 0, 4, 5, 1);
                original.addDecodedHeader(source, 0, 4, 5, 1);
                target.addDecodedHeader(source, 0, 4, 5, 1);
                assertEquals(3, source.refCnt());
            }
            target.appendOrTransferHeaders(original);
            original.release();
            for (ByteBuf source : sources)
                assertEquals(2, source.refCnt());

            assertEquals(27, target.headerSize());
            copy.appendHeaders(target);
            for (ByteBuf source : sources)
                assertEquals(1, source.refCnt());
            target.release();
            assertEquals(27, copy.getValues("Name").size());
        } finally {
            original.release();
            target.release();
            copy.release();
            for (ByteBuf source : sources) {
                assertEquals(1, source.refCnt());

                source.release();
            }
        }
    }

    @Test
    public void rawRemovalReturnsIndependentEntryAndClearReleasesOtherSources() {
        ByteBuf source = input("Name:42", 0);
        HeaderEntryStore store = new HeaderEntryStore();
        DefaultHttpHeaderEntry removed = null;

        try {
            store.addDecoded(source, 0, 4, 5, 2);
            store.addDecoded(source, 0, 4, 5, 2);
            removed = store.remove(0);
            assertEquals(3, source.refCnt());
            store.clear();

            assertEquals(2, source.refCnt());
            assertEquals("42", removed.getValue());
            assertEquals("Name", removed.getName());
            assertEquals(1, source.refCnt());
        } finally {
            store.release();
            if (removed != null) {
                removed.release();
            }
            source.release();
        }
    }

    @Test
    public void recycledMetadataDoesNotRetainAnySource() throws Exception {
        List<WeakReference<ByteBuf>> references = releaseDistinctSources();
        for (int attempt = 0; attempt < 20 && references.stream().anyMatch(reference -> !reference.refersTo(null)); attempt++) {
            System.gc();
            Thread.sleep(100);
        }
        assertTrue(references.stream().allMatch(reference -> reference.refersTo(null)), "recycled arrays retained a source");
    }

    private static List<WeakReference<ByteBuf>> releaseDistinctSources() {
        List<ByteBuf> sources = new ArrayList<>();
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        try {
            for (int i = 0; i < 65; i++) {
                ByteBuf source = new ByteBufProxy(input("Name:42", i % 3)) {
                    @Override
                    public ByteBuf retain() {
                        super.retain();
                        return this;
                    }
                };
                sources.add(source);
                headers.addDecodedHeader(source, 0, 4, 5, 2);
            }

            headers.release();
            for (ByteBuf source : sources) {
                assertEquals(1, source.refCnt());
            }
            return sources.stream().map(WeakReference::new).toList();
        } finally {
            headers.release();
            sources.forEach(ByteBuf::release);
        }
    }

    @Test
    public void scannerKeepsConstantSharedViewCountForFourRawFields() {
        for (int kind = 0; kind < 3; kind++) {
            long active = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            ProtoQueue<ByteBuf> queue = new ProtoQueue<>(8);
            HttpContextImpl.RequestDecodeState state = new HttpContextImpl.RequestDecodeState();
            ByteBuf[] shared = new ByteBuf[1];

            try {
                queue.offerMessage(input("A:1\r\nB:2\r\nC:3\r\nD:4\r\n\r\n", kind));
                assertTrue(state.scanner.scanHeaderLines(queue, state, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                    if (shared[0] == null) {
                        shared[0] = line;
                    } else {
                        assertSame(shared[0], line);
                    }
                    headers.addDecodedHeader(line, ns, nl, vs, vl);
                    assertEquals(2, line.refCnt());
                }));
                assertEquals(1, shared[0].refCnt());
                assertEquals("3", headers.getString("C"));

                headers.release();
                assertTrue(shared[0].isFree());
            } finally {
                headers.release();
                queue.clearAndRelease();
                state.releaseAndReset();
            }

            assertEquals(active, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
        }
    }

    @Test
    public void callbackFailureAfterStoringRowKeepsContainerReferenceValid() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        ProtoQueue<ByteBuf> queue = new ProtoQueue<>(8);
        HttpContextImpl.RequestDecodeState state = new HttpContextImpl.RequestDecodeState();
        ByteBuf[] shared = new ByteBuf[1];

        try {
            queue.offerMessage(input("A:1\r\nB:2\r\n\r\n", 2));
            try {
                state.scanner.scanHeaderLines(queue, state, 512, false, false, (ctx, line, ns, nl, vs, vl) -> {
                    shared[0] = line;
                    headers.addDecodedHeader(line, ns, nl, vs, vl);
                    if (headers.headerSize() == 2) {
                        throw new IllegalArgumentException("callback failed");
                    }
                });
                fail("Expected callback failure");
            } catch (IllegalArgumentException expected) {
                assertEquals("callback failed", expected.getMessage());
            }

            queue.clearAndRelease();

            assertEquals(1, shared[0].refCnt());
            assertEquals("1", headers.getString("A"));
            assertEquals("2", headers.getString("B"));

            headers.release();
            assertTrue(shared[0].isFree());
        } finally {
            headers.release();
            queue.clearAndRelease();
            state.releaseAndReset();
        }
    }

    @Test
    public void partialAndCompleteLinesReleaseEachBackingBlockIndependently() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        ProtoQueue<ByteBuf> queue = new ProtoQueue<>(8);
        HttpContextImpl.RequestDecodeState state = new HttpContextImpl.RequestDecodeState();
        List<ByteBuf> views = new ArrayList<>();
        Http1LineScanner.HeaderLineConsumer<HttpContextImpl.RequestDecodeState> consumer = (ctx, line, ns, nl, vs, vl) -> {
            views.add(line);
            headers.addDecodedHeader(line, ns, nl, vs, vl);
        };

        try {
            queue.offerMessage(input("A:1\r\nB:lo", 2));
            assertFalse(state.scanner.scanHeaderLines(queue, state, 512, false, false, consumer));
            queue.offerMessage(input("ng\r\nC:3\r\n\r\n", 2));

            assertTrue(state.scanner.scanHeaderLines(queue, state, 512, false, false, consumer));
            assertEquals(3, views.size());
            for (ByteBuf view : views)
                assertEquals(1, view.refCnt());
            headers.removeHeader("B");

            assertTrue(views.get(1).isFree());
            assertEquals("1", headers.getString("A"));
            assertEquals("3", headers.getString("C"));

            headers.release();
            for (ByteBuf view : views)
                assertTrue(view.isFree());
        } finally {
            headers.release();
            queue.clearAndRelease();
            state.releaseAndReset();
        }
    }
}
