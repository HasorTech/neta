/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.ConcurrentModificationException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "error={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpHeaderEntryReleaseFailureTest extends HttpHeaderReleaseFailureTestSupport {
    public HttpHeaderEntryReleaseFailureTest(boolean error) {
        super(error);
    }

    @Test
    public void entryFailureReleasesItsOtherField() {
        OwnedText name = new OwnedText("Name", this::failRelease);
        OwnedText value = new OwnedText("value", null);
        DefaultHttpHeaderEntry entry = new DefaultHttpHeaderEntry(name, value);

        try {
            assertSame(this.failure, caught(entry::release));
            assertEquals(1, name.releases);
            assertEquals(1, value.releases);
            assertEquals(0, entry.refCnt());
        } finally {
            name.clean();
            value.clean();
        }
    }

    @Test
    public void failedMaterializationDoesNotReleaseTheFieldTwice() {
        OwnedText name = new OwnedText("Name", this::failRelease);
        OwnedText value = new OwnedText("value", null);
        DefaultHttpHeaderEntry entry = new DefaultHttpHeaderEntry(name, value);

        try {
            assertSame(this.failure, caught(entry::getName));
            assertEquals("Name", entry.getName());

            entry.release();

            assertEquals(1, name.releases);
            assertEquals(1, value.releases);
        } finally {
            name.clean();
            value.clean();
        }
    }

    @Test
    public void rawEntryMaterializationFailureLeavesItsOwnedEntryReachable() {
        ByteBuf pin = ascii("Name:value");
        HeaderEntryStore store = new HeaderEntryStore();
        ByteBuf source = new ByteBufProxy(pin) {
            @Override
            public boolean release() {
                super.release();
                failRelease();
                return true;
            }
        };
        store.addDecoded(source, 0, 4, 5, 5);
        try {
            assertSame(this.failure, caught(() -> store.get(0)));
            assertEquals(2, pin.refCnt());
            assertEquals("value", store.get(0).getValue());
            assertSame(this.failure, caught(store::release));
            assertEquals(1, pin.refCnt());
        } finally {
            caught(store::release);
            if (!pin.isFree()) {
                pin.release(pin.refCnt());
            }
        }
    }

    @Test
    public void rawResolvedSourceReentryCannotClearANewRowsSource() {
        verifyResolvedSourceReentry(true);
    }

    @Test
    public void returningRawSourceCallbackCannotClearANewRowsSource() {
        verifyResolvedSourceReentry(false);
    }

    private void verifyResolvedSourceReentry(boolean fail) {
        ByteBuf original = ascii("Name:old");
        ByteBuf replacement = ascii("Next:new");
        HeaderEntryStore store = new HeaderEntryStore();
        boolean[] called = { false };
        ByteBuf source = new ByteBufProxy(original) {
            @Override
            public boolean release() {
                boolean freed = super.release();
                if (!called[0]) {
                    called[0] = true;
                    store.release();
                    store.addDecoded(replacement, 0, 4, 5, 3);
                    if (fail) {
                        failRelease();
                    }
                }
                return freed;
            }
        };
        store.addDecoded(source, 0, 4, 5, 3);
        try {
            assertEquals("Name", store.getName(0));
            if (fail) {
                assertSame(this.failure, caught(() -> store.getValue(0)));
            } else {
                assertEquals("old", store.getValue(0));
            }

            assertEquals("Next", store.getName(0));
            assertEquals("new", store.getValue(0));
            assertEquals(1, original.refCnt());
            assertEquals(1, replacement.refCnt());
        } finally {
            caught(store::release);
            if (!original.isFree()) {
                original.release(original.refCnt());
            }
            if (!replacement.isFree()) {
                replacement.release(replacement.refCnt());
            }
        }
    }

    @Test
    public void rawEntryMaterializationDoesNotReturnAReentrantlyRetiredEntry() {
        ByteBuf original = ascii("Name:old");
        ByteBuf replacement = ascii("Next:new");
        HeaderEntryStore store = new HeaderEntryStore();
        boolean[] called = { false };
        ByteBuf source = new ByteBufProxy(original) {
            @Override
            public boolean release() {
                boolean freed = super.release();
                if (!called[0]) {
                    called[0] = true;
                    store.release();
                    store.addDecoded(replacement, 0, 4, 5, 3);
                }
                return freed;
            }
        };
        store.addDecoded(source, 0, 4, 5, 3);
        try {
            assertInstanceOf(ConcurrentModificationException.class, caught(() -> store.get(0)));
            assertEquals("Next", store.getName(0));
            assertEquals("new", store.getValue(0));

            store.release();

            assertEquals(1, original.refCnt());
            assertEquals(1, replacement.refCnt());
        } finally {
            caught(store::release);
            if (!original.isFree()) {
                original.release(original.refCnt());
            }
            if (!replacement.isFree()) {
                replacement.release(replacement.refCnt());
            }
        }
    }

    @Test
    public void releasedSubclassCannotReplaceAnOrdinaryPooledEntry() {
        DefaultHttpHeaderEntry custom = new DefaultHttpHeaderEntry("Custom", "value") {
            @Override
            public String getValue() {
                return "custom";
            }
        };
        custom.release();
        DefaultHttpHeaderEntry ordinary = DefaultHttpHeaderEntry.newEntry("Ordinary", "expected", false);
        try {
            assertEquals(DefaultHttpHeaderEntry.class, ordinary.getClass());
            assertEquals("expected", ordinary.getValue());
        } finally {
            ordinary.release();
        }
    }

    @Test
    public void valueMaterializationFailureIsNotReleasedTwice() {
        OwnedText value = new OwnedText("value", this::failRelease);
        DefaultHttpHeaderEntry entry = new DefaultHttpHeaderEntry("Name", value);

        try {
            assertSame(this.failure, caught(entry::getValue));
            assertEquals("value", entry.getValue());

            entry.release();
            assertEquals(1, value.releases);
        } finally {
            value.clean();
        }
    }

    @Test
    public void allFailuresAreReportedAfterEveryOwnedFieldIsReleased() {
        RuntimeException secondFailure = new RuntimeException("second release");
        OwnedText first = new OwnedText("first", this::failRelease);
        OwnedText second = new OwnedText("second", () -> {
            throw secondFailure;
        });
        DefaultHttpHeaders headers = new DefaultHttpHeaders().addHeader("First", first).addHeader("Second", second);

        try {
            assertSame(this.failure, caught(headers::release));
            assertArrayEquals(new Throwable[] { secondFailure }, this.failure.getSuppressed());
            assertEquals(1, first.releases);
            assertEquals(1, second.releases);
            assertEquals(0, headers.headerSize());
        } finally {
            first.clean();
            second.clean();
        }
    }
}
