/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

@ParameterizedClass(name = "error={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpHeaderBlockReleaseFailureTest extends HttpHeaderReleaseFailureTestSupport {
    public HttpHeaderBlockReleaseFailureTest(boolean error) {
        super(error);
    }

    @Test
    public void blockFailureReleasesFollowingEntriesAndRawSources() {
        OwnedText first = new OwnedText("first", this::failRelease);
        OwnedText second = new OwnedText("second", null);
        ByteBuf raw = ascii("Raw:buffer");
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("First", first);
        headers.addHeader("Second", second);
        headers.addDecodedHeader(raw, 0, 3, 4, 6);
        try {
            assertSame(this.failure, caught(headers::release));
            assertEquals(1, second.releases);
            assertEquals(1, raw.refCnt());
            assertEquals(0, headers.headerSize());

            headers.release();
            assertEquals(1, first.releases);
        } finally {
            caught(headers::release);
            first.clean();
            second.clean();
            raw.release(raw.refCnt());
        }
    }

    @Test
    public void rawSourceFailureReleasesOtherRawSources() {
        ByteBuf first = ascii("One:value");
        ByteBuf second = ascii("Two:value");
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addDecodedHeader(new ByteBufProxy(first) {
            @Override
            public boolean release() {
                super.release();
                failRelease();
                return true;
            }
        }, 0, 3, 4, 5);
        headers.addDecodedHeader(second, 0, 3, 4, 5);
        try {
            assertSame(this.failure, caught(headers::release));
            assertEquals(1, first.refCnt());
            assertEquals(1, second.refCnt());
            assertEquals(0, headers.headerSize());
        } finally {
            first.release(first.refCnt());
            second.release(second.refCnt());
        }
    }

    @Test
    public void cleanupReentrySeesDetachedHeadersAndPreservesNewEntries() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        OwnedText replacement = new OwnedText("replacement", null);
        OwnedText first = new OwnedText("first", () -> {
            assertEquals(0, headers.headerSize());

            headers.release();
            headers.addHeader("Replacement", replacement);
            failRelease();
        });
        OwnedText second = new OwnedText("second", null);
        headers.addHeader("First", first).addHeader("Second", second);
        try {
            assertSame(this.failure, caught(headers::release));
            assertEquals(1, first.releases);
            assertEquals(1, second.releases);
            assertEquals(1, headers.headerSize());
            assertEquals(0, replacement.releases);

            headers.release();
            assertEquals(1, replacement.releases);
        } finally {
            caught(headers::release);
            first.clean();
            second.clean();
            replacement.clean();
        }
    }

    @Test
    public void overlappingSourceTransferCommitsBeforeSurplusRelease() {
        verifySourceTransfer(false);
    }

    @Test
    public void overlappingSourceTransferCanClearAndRefillBothOwners() {
        verifySourceTransfer(true);
    }

    private void verifySourceTransfer(boolean reenter) {
        ByteBuf pin = ascii("Name:value");
        DefaultHttpHeaders from = new DefaultHttpHeaders();
        DefaultHttpHeaders target = new DefaultHttpHeaders();
        boolean[] called = { false };
        ByteBuf source = new ByteBufProxy(pin) {
            @Override
            public boolean release() {
                boolean freed = super.release();
                if (!called[0]) {
                    called[0] = true;
                    if (reenter) {
                        assertEquals(0, from.headerSize());
                        assertEquals(2, target.headerSize());

                        from.release();
                        target.release();
                        from.addHeader("Fresh", "source");
                        target.addHeader("Fresh", "target");
                    }
                    failRelease();
                }
                return freed;
            }
        };
        from.addDecodedHeader(source, 0, 4, 5, 5);
        target.addDecodedHeader(source, 0, 4, 5, 5);
        try {
            assertSame(this.failure, caught(() -> target.appendOrTransferHeaders(from)));
            if (reenter) {
                assertEquals("source", from.getString("Fresh"));
                assertEquals("target", target.getString("Fresh"));
            } else {
                assertEquals(0, from.headerSize());
                assertEquals(Arrays.asList("value", "value"), target.getValues("Name"));
            }
            from.release();
            target.release();
            assertEquals(1, pin.refCnt());
        } finally {
            caught(from::release);
            caught(target::release);
            if (!pin.isFree()) {
                pin.release(pin.refCnt());
            }
        }
    }

    @Test
    public void sourceTransferReleasesAllSurplusGroupsAfterTheFirstFailure() {
        verifySourceGroups(false);
    }

    @Test
    public void sourceTransferPreservesNonoverlappingGroupsAfterTheFirstFailure() {
        verifySourceGroups(true);
    }

    private void verifySourceGroups(boolean mixed) {
        for (int count : new int[] { 1, 3, 7 }) {
            for (int failAt = 0; failAt < count; failAt += Math.max(1, count - 1)) {
                List<ByteBuf> pins = new ArrayList<>();
                List<ByteBuf> sources = new ArrayList<>();
                DefaultHttpHeaders from = new DefaultHttpHeaders();
                DefaultHttpHeaders target = new DefaultHttpHeaders();
                int failingGroup = failAt;
                boolean[] failed = { false };

                for (int index = 0; index < count; index++) {
                    ByteBuf pin = ascii("Name:" + index);
                    pins.add(pin);
                    int group = index;
                    sources.add(new ByteBufProxy(pin) {
                        @Override
                        public boolean release() {
                            boolean freed = super.release();
                            if (group == failingGroup && !failed[0]) {
                                failed[0] = true;
                                failRelease();
                            }
                            return freed;
                        }
                    });
                    from.addDecodedHeader(sources.get(index), 0, 4, 5, 1);
                }
                List<String> expected = new ArrayList<>();
                for (int index = count - 1; index >= 0; index--) {
                    if (mixed && (index & 1) != 0) {
                        continue;
                    }

                    target.addDecodedHeader(sources.get(index), 0, 4, 5, 1);
                    expected.add(Integer.toString(index));
                }
                for (int index = 0; index < count; index++)
                    expected.add(Integer.toString(index));
                try {
                    assertSame(this.failure, caught(() -> target.appendOrTransferHeaders(from)));
                    assertEquals(0, from.headerSize());
                    assertEquals(expected, target.getValues("Name"));
                    for (ByteBuf pin : pins)
                        assertEquals(2, pin.refCnt());
                    from.release();
                    target.release();
                    for (ByteBuf pin : pins)
                        assertEquals(1, pin.refCnt());
                } finally {
                    caught(from::release);
                    caught(target::release);
                    for (ByteBuf pin : pins)
                        if (!pin.isFree()) {
                            pin.release(pin.refCnt());
                        }
                }
            }
        }
    }
}
