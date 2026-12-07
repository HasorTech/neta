/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.BiConsumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpContentDisposition;

/**
 * Decodes fully buffered multipart bodies using the boundary extracted from {@code Content-Type}.
 * The form-data decoder produces {@link FileUpload} parts with a {@code Content-Disposition}
 * field name. {@link #visitParts} exposes raw MIME headers and payload positions for other subtypes.
 * <h3>Usage Example</h3>
 * <pre>
 *   String boundary = MultipartDecoder.extractBoundary(request.headers().get(HttpHeaderNames.CONTENT_TYPE));
 *   List&lt;FileUpload&gt; parts = MultipartDecoder.decode(request.content(), boundary);
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public final class MultipartDecoder {
    /** Receives the field values and readable-region coordinates of a MIME part. */
    @FunctionalInterface
    public interface PartVisitor {
        /**
         * @param headers unmodifiable map of lowercase names to unmodifiable lists of values.
         *                Names appear in first occurrence order and each list keeps the wire order.
         * @param offset payload start relative to the input's readable region
         * @param length payload size in bytes
         */
        void visit(Map<String, List<String>> headers, int offset, int length);
    }

    /**
     * Extracts the boundary from a {@code Content-Type} header value, for example:
     * {@code "multipart/form-data; boundary=----WebKitFormBoundary"}.
     * @param contentType the complete {@code Content-Type} header value
     * @return the decoded boundary, or {@code null} if absent, malformed or ambiguous
     */
    public static String extractBoundary(String contentType) {
        return HttpHeaderUtils.extractMultipartBoundary(contentType);
    }

    /**
     * Decodes a {@code multipart/form-data} request body.
     * @param body the complete request-body bytes; returns an empty list when passed {@code null} or empty content
     * @param boundary the decoded RFC 2046 boundary, consisting of 1 to 70 permitted characters
     * @return an unmodifiable part list
     * @throws IllegalArgumentException if the boundary violates the RFC 2046 character or length limits
     * @throws HttpContentTooLargeException if {@link MultipartLimits#DEFAULT} is exceeded
     */
    public static List<FileUpload> decode(ByteBuf body, String boundary) {
        return decode(body, boundary, StandardCharsets.UTF_8);
    }

    /**
     * Parses headers with the specified charset and decodes the {@code multipart/form-data} request body.
     * The current implementation skips parts that have no empty-line separator, no {@code name}
     * parameter. Incomplete or malformed boundary framing is rejected.
     * @param body the complete request-body bytes
     * @param boundary the decoded RFC 2046 boundary, consisting of 1 to 70 permitted characters
     * @param charset the charset used to parse headers
     * @return an unmodifiable part list
     * @throws IllegalArgumentException if the boundary violates the RFC 2046 character or length limits
     * @throws HttpContentTooLargeException if {@link MultipartLimits#DEFAULT} is exceeded
     */
    public static List<FileUpload> decode(ByteBuf body, String boundary, Charset charset) {
        return decode(body, boundary, charset, MultipartLimits.DEFAULT);
    }

    /**
     * Decodes with explicit multipart budgets. Limits include skipped parts and raw header line endings.
     * The caller retains ownership of {@code body}; failure releases all parts created by this call.
     * @throws HttpContentTooLargeException if either multipart budget is exceeded (HTTP 413)
     */
    public static List<FileUpload> decode(ByteBuf body, String boundary, Charset charset, MultipartLimits limits) {
        validateBoundary(boundary, limits);
        if (body == null || body.readableBytes() == 0) {
            return Collections.emptyList();
        }

        List<FileUpload> parts = new ArrayList<>(4);
        boolean complete = false;
        try {
            scanParts(body, boundary, limits, false, (headerStart, headerEnd, offset, length) -> {
                Map<String, String> headers = new LinkedHashMap<>(4, 1.0f);
                parseHeaders(body, headerStart, headerEnd, charset, false, headers::put);
                FileUpload part = decodeFormPart(body, headers, offset, length);
                if (part != null) {
                    parts.add(part);
                }
            });
            List<FileUpload> result = Collections.unmodifiableList(parts);
            complete = true;
            return result;
        } finally {
            if (!complete) {
                for (FileUpload part : parts) {
                    part.release();
                }
            }
        }
    }

    /**
     * Visits the MIME parts of a buffered multipart body, decoding field values as ISO-8859-1.
     * The input and its indices remain owned by the caller. The visitor receives positions into
     * the existing body without retaining or copying the payload, and must leave its indices unchanged.
     * If a later part is malformed, earlier visitor calls may already have completed.
     * @param body the complete multipart body
     * @param boundary the decoded RFC 2046 boundary
     * @param limits multipart header and part count budgets
     * @param visitor callback invoked in body order
     * @throws HttpBadRequestException for malformed boundary framing or part headers
     * @throws HttpContentTooLargeException if either multipart budget is exceeded
     */
    public static void visitParts(ByteBuf body, String boundary, MultipartLimits limits, PartVisitor visitor) {
        Objects.requireNonNull(body, "body");
        Objects.requireNonNull(visitor, "visitor");
        validateBoundary(boundary, limits);
        scanParts(body, boundary, limits, true, (headerStart, headerEnd, offset, length) -> {
            Map<String, List<String>> headers = new LinkedHashMap<>(4, 1.0f);
            visitPartHeaders(body, headerStart, headerEnd, (name, value) -> headers.computeIfAbsent(name, key -> new ArrayList<>(1)).add(value));
            headers.replaceAll((name, values) -> Collections.unmodifiableList(values));
            visitor.visit(Collections.unmodifiableMap(headers), offset, length);
        });
    }

    /**
     * Visits fields in a complete MIME part header block, using offsets relative to the reader index.
     * The end offset is exclusive and excludes the empty line separating headers from the part data.
     */
    public static void visitPartHeaders(ByteBuf body, int start, int end, BiConsumer<String, String> visitor) {
        Objects.checkFromToIndex(start, end, body.readableBytes());
        Objects.requireNonNull(visitor, "visitor");
        parseHeaders(body, start, end, StandardCharsets.ISO_8859_1, true, visitor);
    }

    private static void validateBoundary(String boundary, MultipartLimits limits) {
        Objects.requireNonNull(limits, "limits");
        if (!HttpHeaderUtils.isValidMultipartBoundary(boundary)) {
            throw new IllegalArgumentException("invalid multipart boundary");
        }
    }

    @FunctionalInterface
    private interface PartLayoutVisitor {
        void visit(int headerStart, int headerEnd, int bodyOffset, int bodyLength);
    }

    private static void scanParts(ByteBuf body, String boundary, MultipartLimits limits, boolean strictHeaders, PartLayoutVisitor visitor) {
        byte[] delimiter = ("--" + boundary).getBytes(StandardCharsets.US_ASCII);
        int bodyLen = body.readableBytes();
        int pos = findBoundary(body, delimiter, 0, bodyLen);
        if (pos < 0) {
            throw new HttpBadRequestException("Missing multipart opening boundary");
        }

        int partCount = 0;
        while (true) {
            int afterDelim = pos + delimiter.length;
            boolean closing = bodyLen - afterDelim >= 2 && body.getByte(afterDelim) == '-' && body.getByte(afterDelim + 1) == '-';
            afterDelim = boundaryLineEnd(body, closing ? afterDelim + 2 : afterDelim, bodyLen, closing);
            if (closing) {
                return;
            }

            if (partCount == limits.maxParts()) {
                throw new HttpContentTooLargeException("Too many multipart parts", limits.maxParts(), (long) partCount + 1);
            }
            partCount++;

            int nextDelimPos = findBoundary(body, delimiter, afterDelim, bodyLen);
            if (nextDelimPos < 0) {
                throw new HttpBadRequestException("Missing multipart closing boundary");
            }

            // The last line break before the boundary belongs to the delimiter.
            int partEnd = nextDelimPos - 1;
            if (partEnd > 0 && body.getByte(partEnd - 1) == '\r') {
                partEnd--;
            }
            visitPartLayout(body, afterDelim, partEnd, limits.maxHeaderBytes(), strictHeaders, visitor);
            pos = nextDelimPos;
        }
    }

    private static int boundaryLineEnd(ByteBuf body, int pos, int bodyLen, boolean closing) {
        while (pos < bodyLen && (body.getByte(pos) == ' ' || body.getByte(pos) == '\t')) {
            pos++;
        }
        if (closing && pos == bodyLen) {
            return pos;
        }
        if (pos < bodyLen && body.getByte(pos) == '\n') {
            return pos + 1;
        }
        if (bodyLen - pos >= 2 && body.getByte(pos) == '\r' && body.getByte(pos + 1) == '\n') {
            return pos + 2;
        }

        throw new HttpBadRequestException("Invalid multipart boundary line");
    }

    private static void visitPartLayout(ByteBuf data, int start, int end, int maxHeaderBytes, boolean strictHeaders, PartLayoutVisitor visitor) {
        int headerEnd = -1;
        int bodyStart = -1;

        // An empty header section has no preceding field CRLF. Its first line ending starts the body.
        if (start < end && data.getByte(start) == '\n') {
            headerEnd = start;
            bodyStart = start + 1;
        } else if (end - start >= 2 && data.getByte(start) == '\r' && data.getByte(start + 1) == '\n') {
            headerEnd = start;
            bodyStart = start + 2;
        }
        for (int i = start; bodyStart < 0 && i < end - 1 && i - start < maxHeaderBytes; i++) {
            boolean roomForHeaderTerminator = end - i >= 4;
            boolean startsWithCrLf = roomForHeaderTerminator && data.getByte(i) == '\r' && data.getByte(i + 1) == '\n';
            boolean headerTerminator = startsWithCrLf && data.getByte(i + 2) == '\r' && data.getByte(i + 3) == '\n';
            if (headerTerminator) {
                headerEnd = i;
                bodyStart = i + 4;
                break;
            } else if (data.getByte(i) == '\n' && i + 1 < end && data.getByte(i + 1) == '\n') {
                headerEnd = i;
                bodyStart = i + 2;
                break;
            }
        }

        // MIME permits a part with only headers. Their last CRLF still precedes the delimiter's CRLF.
        boolean checkForEmptyHeaders = strictHeaders && bodyStart < 0 && end - start >= 2;
        if (checkForEmptyHeaders && data.getByte(end - 2) == '\r' && data.getByte(end - 1) == '\n') {
            headerEnd = end - 2;
            bodyStart = end;
        }
        if ((bodyStart >= 0 ? bodyStart : end) - start > maxHeaderBytes) {
            throw new HttpContentTooLargeException("Multipart headers too large", maxHeaderBytes, (long) maxHeaderBytes + 1);
        }
        if (headerEnd < 0 || bodyStart < 0) {
            if (strictHeaders) {
                throw new HttpBadRequestException("Missing multipart part header separator");
            }
            return;
        }
        visitor.visit(start, headerEnd, bodyStart, end - bodyStart);
    }

    private static FileUpload decodeFormPart(ByteBuf data, Map<String, String> headers, int bodyStart, int bodyLen) {
        String disposition = headers.get(HttpHeaderNames.CONTENT_DISPOSITION);
        String fieldName = null;
        String filename = null;
        if (disposition != null) {
            fieldName = HttpContentDisposition.parameter(disposition, HttpHeaderValues.NAME);
            filename = HttpContentDisposition.parameter(disposition, HttpHeaderValues.FILENAME);
        }
        if (fieldName == null) {
            return null; // Missing name, so skip the malformed part.
        }

        String contentType = headers.get(HttpHeaderNames.CONTENT_TYPE);

        // Each returned upload owns its payload independently of the caller's input buffer.
        ByteBuf content = bodyLen > 0 ? ByteBufAllocator.DEFAULT.buffer(bodyLen) : ByteBuf.EMPTY;
        try {
            if (bodyLen > 0) {
                data.getBuffer(bodyStart, content, bodyLen);
                content.markWriter();
            }
            return new DefaultFileUpload(fieldName, filename, contentType, content, headers);
        } catch (RuntimeException | Error failure) {
            content.release();
            throw failure;
        }
    }

    private static void parseHeaders(ByteBuf data, int start, int end, Charset charset, boolean strict, BiConsumer<String, String> field) {
        int pos = start;

        while (pos < end) {
            if (data.getByte(pos) == ' ' || data.getByte(pos) == '\t') {
                throw new HttpBadRequestException("Multipart header continuation without a field");
            }

            // A MIME field ends only when the next physical line is not a continuation.
            int lineEnd = -1;
            int nextStart = -1;

            for (int i = pos; i < end; i++) {
                if (data.getByte(i) == '\r' && i + 1 < end && data.getByte(i + 1) == '\n') {
                    lineEnd = i;
                    nextStart = i + 2;
                    if (nextStart < end && (data.getByte(nextStart) == ' ' || data.getByte(nextStart) == '\t')) {
                        i++;
                        lineEnd = -1;
                        continue;
                    }

                    break;
                } else if (data.getByte(i) == '\n') {
                    lineEnd = i;
                    nextStart = i + 1;
                    if (nextStart < end && (data.getByte(nextStart) == ' ' || data.getByte(nextStart) == '\t')) {
                        lineEnd = -1;
                        continue;
                    }

                    break;
                }
            }
            if (lineEnd < 0) {
                lineEnd = end;
                nextStart = end;
            }

            if (lineEnd > pos) {
                int colon = -1;
                for (int i = pos; i < lineEnd; i++) {
                    byte ch = data.getByte(i);
                    if (ch == '\r' || ch == '\n') {
                        throw new HttpBadRequestException("Multipart header continuation without a field");
                    }
                    if (ch == ':') {
                        colon = i;
                        break;
                    }
                    if (strict && (ch <= ' ' || ch == 127)) {
                        throw new HttpBadRequestException("Invalid multipart header name");
                    }
                }
                if (strict && colon <= pos) {
                    throw new HttpBadRequestException("Invalid multipart header field");
                }
                if (colon > pos) {
                    // Trim whitespace around the key boundaries.
                    int keyEnd = colon;
                    while (keyEnd > pos && data.getByte(keyEnd - 1) <= ' ') {
                        keyEnd--;
                    }
                    int keyStart = pos;
                    while (keyStart < keyEnd && data.getByte(keyStart) <= ' ') {
                        keyStart++;
                    }
                    int keyLen = keyEnd - keyStart;

                    // Reuse constants for common header names to avoid extra String allocations.
                    String key;
                    if (keyLen == 19 && regionMatchesBuf(data, keyStart, HttpHeaderNames.CONTENT_DISPOSITION)) {
                        key = HttpHeaderNames.CONTENT_DISPOSITION;
                    } else if (keyLen == 12 && regionMatchesBuf(data, keyStart, HttpHeaderNames.CONTENT_TYPE)) {
                        key = HttpHeaderNames.CONTENT_TYPE;
                    } else {
                        key = StringUtils.lowerCase(data.getString(keyStart, keyLen, StandardCharsets.US_ASCII), Locale.ROOT);
                    }

                    // Trim the value and extract the string directly from the ByteBuf.
                    int valStart = colon + 1;
                    while (valStart < lineEnd && headerWhitespace(data.getByte(valStart), strict)) {
                        valStart++;
                    }
                    int valEnd = lineEnd;
                    while (valEnd > valStart && headerWhitespace(data.getByte(valEnd - 1), strict)) {
                        valEnd--;
                    }
                    String value = valEnd > valStart ? unfold(data.getString(valStart, valEnd - valStart, charset)) : "";
                    if (strict) {
                        for (int i = 0; i < value.length(); i++) {
                            char ch = value.charAt(i);
                            if ((ch < ' ' && ch != '\t') || ch == 127) {
                                throw new HttpBadRequestException("Invalid multipart header value");
                            }
                        }
                    }
                    field.accept(key, value);
                }
            }
            pos = nextStart;
        }
    }

    private static boolean headerWhitespace(byte value, boolean strict) {
        return strict ? value == ' ' || value == '\t' : value <= ' ';
    }

    private static String unfold(String value) {
        int newline = value.indexOf('\n');
        if (newline < 0) {
            return value;
        }

        StringBuilder unfolded = new StringBuilder(value.length());
        int start = 0;

        while (newline >= 0) {
            int end = newline > start && value.charAt(newline - 1) == '\r' ? newline - 1 : newline;
            unfolded.append(value, start, end);
            start = newline + 1;
            newline = value.indexOf('\n', start);
        }

        return unfolded.append(value, start, value.length()).toString();
    }

    /** Extracts the specified parameter from a header value, for example {@code name="field"} -> {@code "field"}. */
    private static int findBoundary(ByteBuf body, byte[] delimiter, int fromIndex, int bodyLen) {
        int max = bodyLen - delimiter.length;
        // A delimiter starts the body or follows a line feed (CRLF also ends in LF).
        boolean lineStart = fromIndex == 0 || body.getByte(fromIndex - 1) == '\n';
        for (int i = fromIndex; i <= max; i++) {
            byte current = body.getByte(i);
            if (lineStart && current == '-' && matchesBoundary(body, delimiter, i)) {
                return i;
            }
            lineStart = current == '\n';
        }
        return -1;
    }

    private static boolean matchesBoundary(ByteBuf body, byte[] delimiter, int start) {
        for (int i = 1; i < delimiter.length; i++) {
            if (body.getByte(start + i) != delimiter[i]) {
                return false;
            }
        }
        return true;
    }

    /** Performs a case-insensitive match between a ByteBuf region and a lowercase ASCII string constant. */
    private static boolean regionMatchesBuf(ByteBuf buf, int offset, String expected) {
        for (int i = 0; i < expected.length(); i++) {
            byte b = buf.getByte(offset + i);
            char c = (b >= 'A' && b <= 'Z') ? (char) (b + 32) : (char) (b & 0xFF);
            if (c != expected.charAt(i)) {
                return false;
            }
        }
        return true;
    }
}
