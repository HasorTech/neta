/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class StreamingServletRequestBodyTest {
    private final NetManager              manager = new NetManager();
    private       NetChannel              channel;
    private       InternalBodyChannel     body;
    private       DefaultHttpRequest      line;
    private       DefaultHttpHeaders      headers;
    private       StreamingServletRequest request;

    @BeforeEach
    public void open() throws Exception {
        this.channel = this.manager.connectSync(new VrtSocketAddress(1), init -> {
        }, VrtSoConfig.asServer());
    }

    @AfterEach
    public void close() throws Exception {
        Thread.interrupted();
        if (this.request != null) {
            this.request.release();
        }
        if (this.headers != null) {
            this.headers.release();
            this.line.release();
        }
        this.manager.shutdown();
    }

    @Test
    public void timeoutDoesNotPublishOrCacheAPartialRawBody() {
        create("application/octet-stream");
        ByteBuf input = offer("partial", false);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getBody);
        assertEquals(408, failure.status().code());
        assertEquals(0, input.refCnt());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getBodyAsString));
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getBodyAsStream));
        assertEquals(0, offer("late", true).refCnt());
    }

    @Test
    public void producerCloseDoesNotAppearAsAnEmptySuccessfulBody() {
        create("application/octet-stream");
        ByteBuf input = offer("partial", false);
        this.body.close();
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getBody);
        assertEquals(400, failure.status().code());
        assertEquals(0, input.refCnt());
    }

    @Test
    public void aDiscardedTerminalChunkIsNotAConsumedTerminalChunk() {
        create("application/octet-stream");
        ByteBuf input = offer("complete on wire but discarded", true);
        this.body.close();

        assertThrows(HttpProtocolException.class, this.request::getBody);
        assertEquals(0, input.refCnt());
    }

    @Test
    public void interruptionDoesNotPublishPartialInputAndKeepsTheInterruptFlag() {
        create("application/octet-stream");
        offer("partial", false);
        Thread.currentThread().interrupt();
        try {
            HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getBody);
            assertEquals(503, failure.status().code());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void completeBodyPreservesEmptyChunksAndTerminalPayload() {
        create("application/octet-stream");
        ByteBuf first = offer("first", false);
        offer("", false);
        ByteBuf last = offer("last", true);
        assertEquals("firstlast", this.request.getBodyAsString());
        assertSame(this.request.getBody(), this.request.getBody());
        assertEquals(0, first.refCnt());
        assertEquals(0, last.refCnt());
    }

    @Test
    public void partiallyReadRawBodyUsesItsRemainingReadableRange() {
        create("text/plain");
        offer("prefix-value", true);
        ByteBuf raw = this.request.getBody();
        raw.skipReadableBytes(7);
        int reader = raw.readerIndex();
        assertEquals("value", this.request.getBodyAsString());
        assertEquals("value", this.request.getBodyAsString("US-ASCII"));
        assertEquals(reader, raw.readerIndex());
        assertEquals(1, raw.refCnt());
        raw.skipReadableBytes(raw.readableBytes());
        assertEquals("", this.request.getBodyAsString());
    }

    @Test
    public void partiallyReadFormBodyUsesItsRemainingReadableRange() {
        create("application/x-www-form-urlencoded");
        offer("prefix-field=value", true);
        ByteBuf raw = this.request.getBody();
        raw.skipReadableBytes(7);
        int reader = raw.readerIndex();
        assertEquals("value", this.request.getParameter("field"));
        assertEquals("one", this.request.getParameter("query"));
        assertNull(this.request.getParameter("prefix-field"));
        assertEquals(reader, raw.readerIndex());
        assertEquals(1, raw.refCnt());
    }

    @Test
    public void partiallyReadMultipartFieldUsesItsRemainingReadableRange() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("prefix-value") + "\r\n--test-boundary--\r\n", true);
        ByteBuf field = this.request.getFileUpload("field").content();
        field.skipReadableBytes(7);
        int reader = field.readerIndex();
        assertEquals("value", this.request.getParameter("field"));
        assertEquals("one", this.request.getParameter("query"));
        assertEquals(reader, field.readerIndex());
        assertEquals(1, field.refCnt());
    }

    @Test
    public void anExplicitEmptyTerminalIsACompleteEmptyBody() {
        create("application/octet-stream");
        offer("", true);

        assertNull(this.request.getBody());
        assertEquals("", this.request.getBodyAsString());
    }

    @Test
    public void aBadTerminalCannotCompleteTheBody() {
        create("application/octet-stream");
        DefaultLastHttpContent terminal = new DefaultLastHttpContent(ByteBuf.wrap(new byte[] { 1 }));
        terminal.markBad("incomplete content");
        this.body.offer(terminal);
        assertEquals(400, assertThrows(HttpProtocolException.class, this.request::getBody).status().code());
    }

    @Test
    public void formFailureDoesNotLeaveAQueryOnlyParameterCache() {
        create("application/x-www-form-urlencoded");
        offer("field=value", false);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getParameterMap);
        assertEquals(408, failure.status().code());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getParameterMap));
        assertSame(failure, assertThrows(HttpProtocolException.class, () -> this.request.getParameter("query")));
    }

    @Test
    public void formSubtypeSuffixDoesNotEnableFormParsing() {
        assertRawMediaType("application/x-www-form-urlencoded-extra");
    }

    @Test
    public void formTypePrefixDoesNotEnableFormParsing() {
        assertRawMediaType("x-application/x-www-form-urlencoded");
    }

    @Test
    public void quotedFormTypeParameterDoesNotEnableFormParsing() {
        assertRawMediaType("text/plain; note=\"application/x-www-form-urlencoded\"");
    }

    @Test
    public void multipartSubtypeSuffixDoesNotEnableMultipartParsing() {
        assertRawMediaType("multipart/form-data-extra; boundary=test-boundary");
    }

    @Test
    public void quotedMultipartTypeParameterDoesNotEnableMultipartParsing() {
        assertRawMediaType("text/plain; note=\"multipart/form-data\"; boundary=test-boundary");
    }

    @Test
    public void formParametersDoNotChangeTheBaseMediaType() {
        create("Application/X-Www-Form-Urlencoded\t; note=\"multipart/form-data\"");
        offer("field=value", true);

        assertFalse(this.request.isMultipart());
        assertEquals("value", this.request.getParameter("field"));
        assertEquals("one", this.request.getParameter("query"));
        assertEquals(2, this.request.getParameterMap().size());
    }

    @Test
    public void upperCaseFormTypeIsIndependentOfTheDefaultLocale() {
        Locale previous = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            create("APPLICATION/X-WWW-FORM-URLENCODED; charset=UTF-8");
            offer("field=value", true);
            assertEquals("value", this.request.getParameter("field"));
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    public void upperCaseMultipartTypeIsIndependentOfTheDefaultLocale() {
        Locale previous = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            create("MULTIPART/FORM-DATA; boundary=test-boundary");
            offer(part("value") + "\r\n--test-boundary--\r\n", true);

            assertTrue(this.request.isMultipart());
            assertEquals("value", this.request.getParameter("field"));
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    public void multipartExplicitCharsetDecodesTextValues() {
        verifyMultipartCharset("text/plain; charset=ISO-8859-1", null, false);
    }

    @Test
    public void multipartQuotedCharsetDecodesTextValues() {
        verifyMultipartCharset("text/plain; charset=\"ISO-8859-1\"", null, false);
    }

    @Test
    public void multipartMimeCommentsPreserveTheExplicitCharset() {
        verifyMultipartCharset("(leading) text/plain; charset=(label)ISO-8859-1 (tail)", null, false);
    }

    @Test
    public void multipartMimeCommentedPlainTextUsesTheFormDefault() {
        verifyMultipartCharset("text (type) / (subtype) plain (tail)", "ISO-8859-1", true);
    }

    @Test
    public void multipartMimeCommentedJsonKeepsItsOwnDefault() {
        verifyMultipartCharset("application (type) / json (tail)", "ISO-8859-1", true, StandardCharsets.UTF_8);
    }

    @Test
    public void multipartMimeMalformedCommentsKeepFailureOwnership() {
        verifyInvalidMultipartCharset("text/plain; charset=ISO-8859-1 (unclosed");
    }

    @Test
    public void multipartDefaultCharsetAppliesToFollowingTextFields() {
        verifyMultipartCharset("text/plain", "ISO-8859-1", false);
    }

    @Test
    public void multipartDefaultCharsetAppliesToEarlierTextFields() {
        verifyMultipartCharset("text/plain", "ISO-8859-1", true);
    }

    @Test
    public void multipartPartCharsetOverridesTheDefaultCharset() {
        verifyMultipartCharset("text/plain; charset=ISO-8859-1", "UTF-8", false);
    }

    @Test
    public void multipartExplicitUtf8CharsetKeepsExistingValues() {
        verifyMultipartCharset("text/plain; charset=UTF-8", null, false, StandardCharsets.UTF_8);
    }

    @Test
    public void multipartCharsetSelectionUsesWholeParametersAndQuotedPairs() {
        verifyMultipartCharset("text/plain; x-charset=US-ASCII; note=\"charset=UTF-8\"; CHARSET=\"ISO-8859-\\1\"", null, false);
    }

    @Test
    public void multipartAbsentContentTypeUsesTheFormCharset() {
        verifyMultipartCharset(null, "ISO-8859-1", true);
    }

    @Test
    public void multipartAbsentCharsetRetainsTheUtf8Default() {
        verifyMultipartCharset(null, null, false, StandardCharsets.UTF_8);
    }

    @Test
    public void multipartExplicitUtf16CharsetPreservesBinaryBytes() {
        verifyMultipartCharset("text/plain; charset=UTF-16LE", null, false, StandardCharsets.UTF_16LE);
    }

    @Test
    public void multipartDefaultLabelRemainsAsciiWithUtf16Text() {
        verifyMultipartCharset("text/plain", "UTF-16LE", true, StandardCharsets.UTF_16LE);
    }

    @Test
    public void multipartDefaultLabelUsesItsOwnExplicitCharset() {
        create("multipart/form-data; boundary=test-boundary");
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        byte[] value = "caf\u00e9".getBytes(StandardCharsets.ISO_8859_1);
        appendTextPart(wire, "field", "text/plain", value);
        appendTextPart(wire, "_charset_", "text/plain; charset=UTF-16LE", "ISO-8859-1".getBytes(StandardCharsets.UTF_16LE));
        wire.writeBytes("--test-boundary--\r\n".getBytes(StandardCharsets.US_ASCII));
        ByteBuf input = ByteBuf.wrap(wire.toByteArray());
        assertTrue(this.body.offer(new DefaultLastHttpContent(input)));
        assertEquals("caf\u00e9", this.request.getParameter("field"));
        assertEquals("ISO-8859-1", this.request.getParameter("_charset_"));
        assertArrayEquals(value, this.request.getFileUpload("field").content().asByteArray());
        assertEquals(0, input.refCnt());
    }

    @Test
    public void multipartFormCharsetDoesNotOverrideJsonEncoding() {
        verifyMultipartCharset("application/json", "ISO-8859-1", false, StandardCharsets.UTF_8);
    }

    @Test
    public void multipartFileCannotSetTheFormCharset() {
        create("multipart/form-data; boundary=test-boundary");
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        wire.writeBytes(("--test-boundary\r\nContent-Disposition: form-data; name=\"_charset_\"; filename=\"charset.txt\"\r\n" + "Content-Type: application/octet-stream; charset=unknown-neta-charset\r\n\r\nunknown-neta-charset\r\n").getBytes(StandardCharsets.US_ASCII));
        appendTextPart(wire, "field", null, "caf\u00e9".getBytes(StandardCharsets.UTF_8));
        wire.writeBytes("--test-boundary--\r\n".getBytes(StandardCharsets.US_ASCII));
        ByteBuf input = ByteBuf.wrap(wire.toByteArray());
        assertTrue(this.body.offer(new DefaultLastHttpContent(input)));
        assertEquals("caf\u00e9", this.request.getParameter("field"));
        assertNull(this.request.getParameter("_charset_"));
        assertArrayEquals("unknown-neta-charset".getBytes(StandardCharsets.US_ASCII), this.request.getFileUpload("_charset_").content().asByteArray());
        assertEquals(0, input.refCnt());
    }

    @Test
    public void multipartUnsupportedDefaultCharsetIsRejected() {
        verifyInvalidMultipartCharset("text/plain", "unknown-neta-charset");
    }

    @Test
    public void multipartInvalidCharsetDoesNotPublishPartialParameters() {
        verifyInvalidMultipartCharset("text/plain; charset=unknown-neta-charset");
    }

    @Test
    public void multipartConflictingCharsetsAreRejected() {
        verifyInvalidMultipartCharset("text/plain; charset=UTF-8; CHARSET=ISO-8859-1");
    }

    @Test
    public void multipartTruncatedCharsetIsRejected() {
        verifyInvalidMultipartCharset("text/plain; charset=\"UTF-8");
    }

    private void verifyInvalidMultipartCharset(String type) {
        verifyInvalidMultipartCharset(type, null);
    }

    private void verifyInvalidMultipartCharset(String type, String defaultCharset) {
        create("multipart/form-data; boundary=test-boundary");
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        appendTextPart(wire, "first", null, new byte[] { 'v' });
        appendTextPart(wire, "field", type, new byte[] { 'x' });
        if (defaultCharset != null) {
            appendTextPart(wire, "_charset_", null, defaultCharset.getBytes(StandardCharsets.US_ASCII));
        }
        wire.writeBytes("--test-boundary--\r\n".getBytes(StandardCharsets.US_ASCII));
        ByteBuf input = ByteBuf.wrap(wire.toByteArray());
        assertTrue(this.body.offer(new DefaultLastHttpContent(input)));
        ByteBuf part = this.request.getFileUpload("field").content();
        part.retain();
        try {
            HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getParameterMap);
            assertEquals(400, failure.status().code());
            assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getParameterMap));
            assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getBody));
            assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getFileUploads));
            assertEquals(0, input.refCnt());
            assertEquals(2, part.refCnt());
            this.request.release();

            assertEquals(1, part.refCnt());
            assertArrayEquals(new byte[] { 'x' }, part.asByteArray());
        } finally {
            part.release();
        }
    }

    private void verifyMultipartCharset(String type, String defaultCharset, boolean lateDefault) {
        verifyMultipartCharset(type, defaultCharset, lateDefault, StandardCharsets.ISO_8859_1);
    }

    private void verifyMultipartCharset(String type, String defaultCharset, boolean lateDefault, Charset charset) {
        create("multipart/form-data; boundary=test-boundary");
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        if (defaultCharset != null && !lateDefault) {
            appendTextPart(wire, "_charset_", null, defaultCharset.getBytes(StandardCharsets.US_ASCII));
        }
        byte[] value = "caf\u00e9".getBytes(charset);
        appendTextPart(wire, "field", type, value);
        if (defaultCharset != null && lateDefault) {
            appendTextPart(wire, "_charset_", null, defaultCharset.getBytes(StandardCharsets.US_ASCII));
        }
        wire.writeBytes("--test-boundary--\r\n".getBytes(StandardCharsets.US_ASCII));
        ByteBuf input = ByteBuf.wrap(wire.toByteArray());
        assertTrue(this.body.offer(new DefaultLastHttpContent(input)));
        assertEquals("caf\u00e9", this.request.getParameter("field"));
        assertEquals("one", this.request.getParameter("query"));
        assertEquals(defaultCharset, this.request.getParameter("_charset_"));
        assertArrayEquals(value, this.request.getFileUpload("field").content().asByteArray());
        assertEquals(0, input.refCnt());
    }

    private static void appendTextPart(ByteArrayOutputStream wire, String name, String type, byte[] value) {
        String headers = "--test-boundary\r\nContent-Disposition: form-data; name=\"" + name + "\"\r\n" + (type == null ? "" : "Content-Type: " + type + "\r\n") + "\r\n";
        wire.writeBytes(headers.getBytes(StandardCharsets.US_ASCII));
        wire.writeBytes(value);
        wire.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
    }

    private void assertRawMediaType(String contentType) {
        create(contentType);
        offer("field=value", true);

        assertFalse(this.request.isMultipart());
        assertNull(this.request.getParameter("field"));
        assertEquals("one", this.request.getParameter("query"));
        assertTrue(this.request.getFileUploads().isEmpty());
        assertEquals("field=value", this.request.getBodyAsString());
    }

    @Test
    public void missingMultipartBoundaryFailsAndReleasesQueuedInput() {
        assertInvalidBoundary("multipart/form-data");
    }

    @Test
    public void aBoundaryInsideAnotherQuotedParameterCannotNameTheBody() {
        assertInvalidBoundary("multipart/form-data; note=\"x; boundary=test-boundary\"");
    }

    @Test
    public void duplicateMultipartBoundariesAreNotSelectedArbitrarily() {
        assertInvalidBoundary("multipart/form-data; boundary=test-boundary; boundary=other");
    }

    @Test
    public void quotedUnknownParameterDoesNotHideTheRealBoundary() {
        create("multipart/form-data; note=\"x; boundary=wrong\"; boundary=test-boundary");
        offer(part("value") + "\r\n--test-boundary--\r\n", true);
        assertEquals("value", this.request.getParameter("field"));
    }

    @Test
    public void quotedPairInBoundaryIsDecodedBeforeReadingTheBody() {
        create("multipart/form-data; boundary=\"test\\-boundary\"");
        offer(part("value") + "\r\n--test-boundary--\r\n", true);
        assertEquals("value", this.request.getParameter("field"));
    }

    private void assertInvalidBoundary(String contentType) {
        create(contentType);
        ByteBuf input = offer(part("value") + "\r\n--test-boundary--\r\n", true);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getFileUploads);
        assertEquals(400, failure.status().code());
        assertEquals(0, input.refCnt());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getParameterMap));
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getBody));
    }

    @Test
    public void discardingAnIncompleteBodyStillReportsFailure() {
        create("application/octet-stream");
        ByteBuf input = offer("partial", false);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::discardUnreadBody);
        assertEquals(408, failure.status().code());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::discardUnreadBody));
        assertEquals(0, input.refCnt());
    }

    @Test
    public void partialMultipartDoesNotReturnAFileOrAnEmptySuccess() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("abc"), false);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getFileUploads);
        assertEquals(408, failure.status().code());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getFileUploads));
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getBody));
    }

    @Test
    public void multipartClosingBoundaryDoesNotReplaceTheHttpMessageEnd() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("abc") + "\r\n--test-boundary--\r\n", false);
        assertEquals(408, assertThrows(HttpProtocolException.class, this.request::getFileUploads).status().code());
    }

    @Test
    public void multipartParameterFailureIsNotCachedAsAnEmptyMap() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("abc"), false);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getParameterMap);
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getParameterMap));
    }

    @Test
    public void completeHttpFramingDoesNotHideAMissingMultipartClosingBoundary() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("abc"), true);
        assertEquals(400, assertThrows(HttpProtocolException.class, this.request::getFileUploads).status().code());
    }

    @Test
    public void completeMultipartDrainsItsEpilogueAndPreservesThePart() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("abc") + "\r\n--test-boundary--\r\n", false);
        ByteBuf epilogue = offer("epilogue", true);
        assertEquals(1, this.request.getFileUploads().size());
        assertEquals("abc", this.request.getFileUpload("field").content().getString(0, 3, StandardCharsets.US_ASCII));
        assertEquals(0, epilogue.refCnt());
        assertThrows(IllegalStateException.class, this.request::getBody);
    }

    @Test
    public void multipartFromACachedRawBodyDoesNotConsumeTheCache() {
        create("multipart/form-data; boundary=test-boundary");
        String data = part("abc") + "\r\n--test-boundary--\r\n";
        offer(data, true);
        ByteBuf raw = this.request.getBody();
        int reader = raw.readerIndex();
        assertEquals("abc", this.request.getParameter("field"));
        assertEquals(reader, raw.readerIndex());
        assertSame(raw, this.request.getBody());
        assertEquals(data, this.request.getBodyAsString());
    }

    @Test
    public void cachedRawBodyStillRequiresTheMultipartClosingBoundary() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("abc"), true);
        assertNotNull(this.request.getBody());
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getFileUploads);
        assertEquals(400, failure.status().code());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getFileUploads));
    }

    @Test
    public void aPartialBoundaryPrefixRemainsPartOfTheFile() {
        create("multipart/form-data; boundary=test-boundary");
        String value = "one\r\n--test-boundar-x\r\n--test-boundar\rXtwo";
        offer(part(value) + "\r\n--test-boundary--\r\n", true);
        ByteBuf file = this.request.getFileUpload("field").content();
        assertEquals(value, file.getString(0, file.readableBytes(), StandardCharsets.US_ASCII));
    }

    @Test
    public void anInvalidBoundarySuffixFailsWithoutPublishingPartialParts() {
        create("multipart/form-data; boundary=test-boundary");
        offer(part("one\r\n--test-boundary-x") + "\r\n--test-boundary--\r\n", true);
        HttpProtocolException failure = assertThrows(HttpProtocolException.class, this.request::getFileUploads);
        assertEquals(400, failure.status().code());
        assertSame(failure, assertThrows(HttpProtocolException.class, this.request::getFileUploads));
    }

    @Test
    public void failureInALaterPartReleasesCompletedAndInProgressParts() {
        String data = part("first") + "\r\n--test-boundary\r\n" + "Content-Disposition: form-data; name=\"other\"\r\n\r\nunfinished";
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        assertThrows(HttpProtocolException.class, () -> StreamingMultipartDecoder.decode(new ByteArrayInputStream(data.getBytes(StandardCharsets.US_ASCII)), "test-boundary", MultipartLimits.DEFAULT));
        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    @Test
    public void inputCloseFailureReleasesAllParsedParts() {
        String data = part("abc") + "\r\n--test-boundary--\r\n";
        ByteArrayInputStream input = new ByteArrayInputStream(data.getBytes(StandardCharsets.US_ASCII)) {
            @Override
            public void close() throws IOException {
                throw new IOException("input close failed");
            }
        };
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        assertThrows(HttpProtocolException.class, () -> StreamingMultipartDecoder.decode(input, "test-boundary", MultipartLimits.DEFAULT));
        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    private void create(String contentType) {
        this.body = new InternalBodyChannel(16, BackpressureStrategy.FAST_FAIL, this.channel);
        this.line = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload?query=one");
        this.headers = new DefaultHttpHeaders();
        this.headers.setHeader(HttpHeaderNames.CONTENT_TYPE, contentType);
        this.request = new StreamingServletRequest(this.line, this.headers, this.body, this.channel, false, null, 25);
    }

    private ByteBuf offer(String content, boolean last) {
        ByteBuf data = ByteBuf.wrap(content.getBytes(StandardCharsets.US_ASCII));
        assertTrue(this.body.offer(last ? new DefaultLastHttpContent(data) : new DefaultHttpContent(data)));
        return data;
    }

    private static String part(String value) {
        return "--test-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\n" + value;
    }
}
