/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.List;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HeaderEnumerationReentryTest {
    @Test
    public void enumerationRejectsNameReleaseReplacingItsRow() {
        verifyReentry(true, false, false);
    }

    @Test
    public void enumerationRejectsValueReleaseReplacingItsSensitivity() {
        verifyReentry(false, false, false);
    }

    @Test
    public void appendRejectsNameReleaseRecyclingItsEntry() {
        verifyReentry(true, true, false);
    }

    @Test
    public void appendRejectsValueReleaseRecyclingItsSensitivity() {
        verifyReentry(false, true, false);
    }

    @Test
    public void selfAppendRejectsNameReleaseReplacingItsSource() {
        verifyReentry(true, true, true);
    }

    @Test
    public void selfAppendRejectsValueReleaseReplacingItsSource() {
        verifyReentry(false, true, true);
    }

    private void verifyReentry(boolean name, boolean append, boolean self) {
        DefaultHttpHeaders source = new DefaultHttpHeaders();
        DefaultHttpHeaders target = self ? source : new DefaultHttpHeaders();
        List<String> observed = new ArrayList<>();
        ReentrantText field = new ReentrantText(name ? "X-Original" : "original", () -> {
            source.clearHeader();
            source.addHeader("X-Replacement", "replacement", false);
        });
        DefaultHttpHeaderEntry entry = DefaultHttpHeaderEntry.newEntry(name ? field : "X-Original", name ? "original" : field, true);
        source.addHeaderEntry(entry);
        try {
            assertThrows(ConcurrentModificationException.class, () -> {
                if (append) {
                    target.appendHeaders(source);
                } else {
                    source.forEachHeader((key, value, sensitive) -> observed.add(key + "=" + value + ":" + sensitive));
                }
            });
            assertTrue(observed.isEmpty(), observed.toString());
            assertEquals(self ? 1 : 0, target.headerSize());
            assertEquals("replacement", source.getString("X-Replacement"));
            assertFalse(source.containsHeader("X-Original"));
            assertEquals(1, field.releases);
            assertEquals(0, field.buffer.refCnt());
        } finally {
            source.release();
            if (!self) {
                target.release();
            }
            if (field.buffer.refCnt() > 0) {
                field.buffer.release(field.buffer.refCnt());
            }
        }
    }

    @Test
    public void rawSourceReleaseCannotChangeTheEnumeratedSensitivity() {
        DefaultHttpHeaders source = new DefaultHttpHeaders();
        ByteBuf raw = ByteBuf.wrap("Name:value".getBytes(StandardCharsets.US_ASCII));
        List<String> observed = new ArrayList<>();
        source.addDecodedHeader(new ByteBufProxy(raw) {
            @Override
            public boolean release() {
                boolean result = super.release();
                source.clearHeader();
                source.addHeader("Replacement", "new", true);
                return result;
            }
        }, 0, 4, 5, 5);
        try {
            assertThrows(ConcurrentModificationException.class, () -> source.forEachHeader((name, value, sensitive) -> observed.add(name + "=" + value + ":" + sensitive)));
            assertTrue(observed.isEmpty(), observed.toString());
            assertEquals("new", source.getString("Replacement"));
            assertEquals(1, raw.refCnt());
        } finally {
            source.release();
            raw.release(raw.refCnt());
        }
    }

    @Test
    public void consumerMutationStopsBeforeVisitingNewFields() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders().addHeader("Original", "old");
        List<String> observed = new ArrayList<>();

        try {
            assertThrows(ConcurrentModificationException.class, () -> headers.forEachHeader((name, value, sensitive) -> {
                observed.add(name);
                if (observed.size() == 1) {
                    headers.addHeader("New", "new");
                }
            }));
            assertEquals(List.of("Original"), observed);
            assertEquals(2, headers.headerSize());
        } finally {
            headers.release();
        }
    }

    @Test
    public void exposingAnImmutableFieldDuringEnumerationPreservesTheField() {
        HeaderEntryStore headersStore = new HeaderEntryStore(8);
        DefaultHttpHeaders headers = new DefaultHttpHeaders(headersStore).addHeader("Original", "one", true);
        try {
            headers.forEachHeader((name, value, sensitive) -> {
                DefaultHttpHeaderEntry entry = headersStore.get(0);
                assertEquals("one", entry.getValue());
                assertEquals("Original", name);
                assertEquals("one", value);
                assertTrue(sensitive);
                assertTrue(entry.isSensitive());
            });
        } finally {
            headers.release();
        }
    }

    @Test
    public void replacingAnImmutableFieldDuringEnumerationFailsEvenWhenSizeIsUnchanged() {
        HeaderEntryStore headersStore = new HeaderEntryStore(8);
        DefaultHttpHeaders headers = new DefaultHttpHeaders(headersStore).addHeader("Original", "one", true);
        try {
            assertThrows(ConcurrentModificationException.class, () -> headers.forEachHeader((name, value, sensitive) -> {
                DefaultHttpHeaderEntry previous = headersStore.set(0, new DefaultHttpHeaderEntry("Original", "two"));
                previous.release();
            }));
            assertEquals("two", headers.getString("Original"));
        } finally {
            headers.release();
        }
    }

    @Test
    public void stableEnumerationAndSelfAppendPreserveOrderAndSensitivity() {
        DefaultHttpHeaders source = new DefaultHttpHeaders().addHeader("Name", "one", true).addHeader("Name", "two", false);
        DefaultHttpHeaders copy = new DefaultHttpHeaders();

        try {
            source.appendHeaders(source);
            copy.appendHeaders(source);
            source.release();
            List<String> observed = new ArrayList<>();
            copy.forEachHeader((name, value, sensitive) -> observed.add(name + "=" + value + ":" + sensitive));
            assertEquals(List.of("Name=one:true", "Name=two:false", "Name=one:true", "Name=two:false"), observed);
        } finally {
            source.release();
            copy.release();
        }
    }

    @Test
    public void sameSizeReplacementCannotChangeTheCurrentEnumeratedValue() {
        DefaultHttpHeaders source = new DefaultHttpHeaders();
        ReentrantText field = new ReentrantText("Original", () -> source.setHeader("Original", "new"));
        source.addHeader(field, "old");
        List<String> observed = new ArrayList<>();
        try {
            assertThrows(ConcurrentModificationException.class, () -> source.forEachHeader((name, value, sensitive) -> observed.add(name + "=" + value)));
            assertTrue(observed.isEmpty(), observed.toString());
            assertEquals("new", source.getString("Original"));
            assertEquals(1, field.releases);
            assertEquals(0, field.buffer.refCnt());
        } finally {
            source.release();
            if (field.buffer.refCnt() > 0) {
                field.buffer.release(field.buffer.refCnt());
            }
        }
    }

    @Test
    public void failedSelfAppendKeepsOnlyOriginalAndCallbackFields() {
        DefaultHttpHeaders source = new DefaultHttpHeaders().addHeader("Prefix", "stable");
        ReentrantText field = new ReentrantText("Last", () -> source.addHeader("Callback", "new"));
        source.addHeader(field, "old");
        try {
            assertThrows(ConcurrentModificationException.class, () -> source.appendHeaders(source));
            assertEquals(List.of("stable"), source.getValues("Prefix"));
            assertEquals(List.of("old"), source.getValues("Last"));
            assertEquals(List.of("new"), source.getValues("Callback"));
            assertEquals(3, source.headerSize());
        } finally {
            source.release();
            if (field.buffer.refCnt() > 0) {
                field.buffer.release(field.buffer.refCnt());
            }
        }
    }

    private static final class ReentrantText implements CharSequence, Release {
        private final String   text;
        private final ByteBuf  buffer;
        private final Runnable callback;
        private       int      releases;

        private ReentrantText(String text, Runnable callback) {
            this.text = text;
            this.buffer = ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
            this.callback = callback;
        }

        @Override
        public int length() {
            return this.text.length();
        }

        @Override
        public char charAt(int index) {
            return this.text.charAt(index);
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return this.text.subSequence(start, end);
        }

        @Override
        public String toString() {
            return this.text;
        }

        @Override
        public void release() {
            this.releases++;
            this.buffer.release();
            this.callback.run();
        }
    }
}
