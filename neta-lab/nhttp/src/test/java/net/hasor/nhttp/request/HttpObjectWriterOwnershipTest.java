/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.request;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ParameterizedClass(autoCloseArguments = false, name = "version={0}", quoteTextArguments = false)
@MethodSource("versions")
public class HttpObjectWriterOwnershipTest extends RequestHttpObjectTestSupport {

    public static Collection<Object[]> versions() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0 }, new Object[] { HttpVersion.HTTP_1_1 }, new Object[] { HttpVersion.HTTP_2_0 });
    }

    private final HttpVersion version;

    public HttpObjectWriterOwnershipTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    public void relativeTargetRejectionReleasesAllPreparedParts() throws Exception {
        verifyOwnership("/upload", false);
    }

    @Test
    public void missingAuthorityRejectionReleasesAllPreparedParts() throws Exception {
        verifyOwnership("http:/upload", false);
    }

    @Test
    public void successfulSerializationTransfersPartsUntilOutputRelease() throws Exception {
        verifyOwnership("http://example.test/upload", true);
    }

    @Test
    public void invalidArgumentsDoNotPrepareBody() {
        AtomicInteger preparations = new AtomicInteger();
        Request request = new Request.Builder().url("http://example.test/upload").post(new ContentBody() {
            @Override
            protected PreparedBody doPrepare() {
                preparations.incrementAndGet();
                return PreparedBody.single(ByteBuf.EMPTY, null, 0L);
            }
        }).build();
        HttpObjectWriter writer = new HttpObjectWriter();
        assertThrows(IllegalArgumentException.class, () -> writer.write(null, version));
        assertThrows(IllegalArgumentException.class, () -> writer.write(request, null));
        assertEquals(0, preparations.get());
    }

    private void verifyOwnership(String target, boolean success) throws Exception {
        ByteBuf first = ByteBuf.wrap(new byte[] { 'a' });
        ByteBuf second = ByteBuf.wrap(new byte[] { 'b' });
        AtomicInteger preparations = new AtomicInteger();
        HttpObject[] output = null;

        try {
            Request request = new Request.Builder().url(target).post(new ContentBody() {
                @Override
                protected PreparedBody doPrepare() {
                    preparations.incrementAndGet();
                    return PreparedBody.ofParts(List.of(first.retain(), ByteBuf.EMPTY, first.retain(), second.retain()), "text/plain", null);
                }
            }).build();
            if (success) {
                output = write(request, version);
                assertEquals("aab", aggregateText(output));
                assertEquals(3, first.refCnt());
                assertEquals(2, second.refCnt());
                release(output);
                output = null;
            } else {
                assertThrows(IllegalArgumentException.class, () -> write(request, version));
            }

            assertEquals(1, preparations.get());
            assertEquals(1, first.refCnt(), "only caller's first reference remains");
            assertEquals(1, second.refCnt(), "only caller's second reference remains");
        } finally {
            release(output);
            // Preserve caller references through the assertion, then clean a failing probe too.
            while (first.refCnt() > 0)
                first.release();
            while (second.refCnt() > 0)
                second.release();
        }
    }
}
