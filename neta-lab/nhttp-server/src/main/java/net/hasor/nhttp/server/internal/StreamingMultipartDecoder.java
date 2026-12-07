/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufOutputStream;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpContentTooLargeException;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaderValues;
import net.hasor.neta.codec.http.headers.HttpContentDisposition;
import net.hasor.neta.codec.http.multipart.DefaultFileUpload;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartLimits;

/**
 * Streaming multipart/form-data decoder backed by {@link InternalBodyChannel}.
 *
 * <p>Unlike {@code MultipartDecoder}, this parser does not materialize the whole request body
 * into one aggregated buffer. Each part is decoded incrementally and stored in its own spillable
 * {@link ByteBuf}.</p>
 */
final class StreamingMultipartDecoder {
    private StreamingMultipartDecoder() {
    }

    static List<FileUpload> decode(InternalBodyChannel bodyChannel, String boundary, long chunkReadTimeoutMillis, MultipartLimits limits) {
        if (bodyChannel == null || StringUtils.isEmpty(boundary)) {
            return Collections.emptyList();
        }

        return decode(new BodyChannelInputStream(bodyChannel, chunkReadTimeoutMillis), boundary, limits);
    }

    static List<FileUpload> decode(InputStream input, String boundary, MultipartLimits limits) {
        Objects.requireNonNull(limits, "limits");
        List<FileUpload> parts = new ArrayList<>(4);
        boolean complete = false;

        try {
            try (InputStream in = input) {
                boolean finished = !consumeFirstBoundary(in, boundary);
                int partCount = 0;

                while (!finished) {
                    if (partCount == limits.maxParts()) {
                        throw new HttpContentTooLargeException("Too many multipart parts", limits.maxParts(), (long) partCount + 1);
                    }

                    partCount++;

                    Map<String, String> headers = readHeaders(in, limits.maxHeaderBytes());
                    if (headers == null) {
                        throw new HttpBadRequestException("Incomplete multipart headers");
                    }

                    PartContent partContent = readPartContent(in, boundary);
                    boolean owned = false;

                    try {
                        FileUpload fileUpload = toFileUpload(headers, partContent.content);
                        if (fileUpload != null) {
                            parts.add(fileUpload);
                            owned = true;
                        }
                    } finally {
                        if (!owned && partContent.content != null) {
                            partContent.content.release();
                        }
                    }
                    finished = partContent.lastPart;
                }

                // A MIME closing boundary does not terminate the surrounding HTTP message.
                in.transferTo(OutputStream.nullOutputStream());
            }
            List<FileUpload> result = Collections.unmodifiableList(parts);
            complete = true;
            return result;
        } catch (IOException e) {
            throw new HttpBadRequestException("Unable to read multipart body", e);
        } finally {
            if (!complete) {
                for (FileUpload part : parts) {
                    part.release();
                }
            }
        }
    }

    private static boolean consumeFirstBoundary(InputStream in, String boundary) throws IOException {
        String expected = "--" + boundary;
        int matched = 0;
        int value;
        // Preamble text is discarded, never accumulated as a potentially unbounded line.
        while ((value = in.read()) >= 0) {
            if (value == '\r') {
                if (in.read() != '\n') {
                    throw new HttpBadRequestException("Invalid multipart line ending");
                }
                matched = 0;
            } else if (value == '\n') {
                matched = 0;
            } else if (matched >= 0 && value == expected.charAt(matched)) {
                if (++matched == expected.length()) {
                    return !readBoundaryEnd(in);
                }
            } else {
                matched = -1;
            }
        }
        throw new HttpBadRequestException("Missing multipart opening boundary");
    }

    private static Map<String, String> readHeaders(InputStream in, int maxHeaderBytes) throws IOException {
        Map<String, String> headers = new LinkedHashMap<>(4, 1.0f);
        String key = null;
        String value = null;
        StringBuilder folded = null;
        ByteArrayOutputStream lineBytes = new ByteArrayOutputStream(Math.min(128, maxHeaderBytes));
        int consumed = 0;

        while ((consumed = readHeaderLine(in, lineBytes, consumed, maxHeaderBytes)) >= 0) {
            String line = lineBytes.toString(StandardCharsets.UTF_8);
            if (StringUtils.isNotEmpty(line) && (line.charAt(0) == ' ' || line.charAt(0) == '\t')) {
                if (key == null) {
                    throw new HttpBadRequestException("Multipart header continuation without a field");
                }

                if (folded == null) {
                    folded = new StringBuilder(value);
                }
                folded.append(line);
                continue;
            }

            if (key != null) {
                headers.put(key, (folded == null ? value : folded.toString()).trim());
                key = null;
                folded = null;
            }
            if (StringUtils.isEmpty(line)) {
                return headers;
            }

            int colon = line.indexOf(':');
            if (colon <= 0) {
                continue;
            }

            key = StringUtils.lowerCase(line.substring(0, colon).trim(), Locale.ROOT);
            value = line.substring(colon + 1);
        }

        return null;
    }

    private static FileUpload toFileUpload(Map<String, String> headers, ByteBuf content) {
        String disposition = headers.get(HttpHeaderNames.CONTENT_DISPOSITION);
        String fieldName = HttpContentDisposition.parameter(disposition, HttpHeaderValues.NAME);
        if (fieldName == null) {
            return null;
        }

        String filename = HttpContentDisposition.parameter(disposition, HttpHeaderValues.FILENAME);
        String contentType = headers.get(HttpHeaderNames.CONTENT_TYPE);
        return new DefaultFileUpload(fieldName, filename, contentType, content, headers);
    }

    private static PartContent readPartContent(InputStream in, String boundary) throws IOException {
        byte[] delimiter = ("\r\n--" + boundary).getBytes(StandardCharsets.US_ASCII);
        int[] lps = buildLps(delimiter);

        ByteBuf contentBuffer = ByteBufAllocator.DEFAULT.swapFile();
        ByteBufOutputStream out = new ByteBufOutputStream(contentBuffer);
        ByteQueue pending = new ByteQueue(delimiter.length);
        int matched = 0;

        try {
            while (true) {
                int nextByte = in.read();
                if (nextByte < 0) {
                    throw new HttpBadRequestException("Missing multipart closing boundary");
                }

                byte value = (byte) nextByte;
                pending.addLast(value);
                matched = advanceKmp(delimiter, lps, matched, value);

                // Only the suffix that still matches the delimiter needs to stay buffered.
                while (pending.size() > matched) {
                    out.write(pending.removeFirst() & 0xFF);
                }

                if (matched == delimiter.length) {
                    pending.clear();
                    return finalizePart(contentBuffer, readBoundaryEnd(in));
                }
            }
        } catch (IOException | RuntimeException | Error e) {
            contentBuffer.release();
            throw e;
        }
    }

    private static PartContent finalizePart(ByteBuf contentBuffer, boolean lastPart) {
        contentBuffer.markWriter();
        return new PartContent(contentBuffer, lastPart);
    }

    private static boolean readBoundaryEnd(InputStream in) throws IOException {
        int next = in.read();
        boolean closing = next == '-';
        if (closing) {
            if (in.read() != '-') {
                throw new HttpBadRequestException("Invalid multipart closing boundary");
            }
            next = in.read();
        }
        while (next == ' ' || next == '\t') {
            next = in.read();
        }
        // A closing boundary may end at EOF.
        if ((next < 0 && closing) ||
                // Otherwise accept LF or read the LF after CR.
                next == '\n' || (next == '\r' && in.read() == '\n')) {
            return closing;
        }

        throw new HttpBadRequestException("Invalid multipart boundary line");
    }

    private static int[] buildLps(byte[] pattern) {
        int[] lps = new int[pattern.length];
        int len = 0;

        for (int i = 1; i < pattern.length; i++) {
            while (len > 0 && pattern[i] != pattern[len]) {
                len = lps[len - 1];
            }
            if (pattern[i] == pattern[len]) {
                len++;
                lps[i] = len;
            }
        }

        return lps;
    }

    private static int advanceKmp(byte[] pattern, int[] lps, int matched, byte value) {
        while (matched > 0 && value != pattern[matched]) {
            matched = lps[matched - 1];
        }
        if (value == pattern[matched]) {
            matched++;
        }
        return matched;
    }

    private static int readHeaderLine(InputStream in, ByteArrayOutputStream line, int consumed, int maxHeaderBytes) throws IOException {
        line.reset();
        boolean carriageReturn = false;
        while (true) {
            int value = in.read();
            if (value < 0) {
                if (carriageReturn) {
                    throw new HttpBadRequestException("Invalid multipart line ending");
                }
                return -1;
            }
            if (consumed == maxHeaderBytes) {
                throw new HttpContentTooLargeException("Multipart headers too large", maxHeaderBytes, (long) maxHeaderBytes + 1);
            }

            consumed++;
            if (carriageReturn && value != '\n') {
                throw new HttpBadRequestException("Invalid multipart line ending");
            }
            if (value == '\n') {
                return consumed;
            }
            if (value == '\r') {
                carriageReturn = true;
                continue;
            }

            line.write(value);
        }
    }

    private record PartContent(ByteBuf content, boolean lastPart) {

        @Override
            public boolean equals(Object obj) {
                return obj instanceof PartContent other && Objects.equals(this.content, other.content) && this.lastPart == other.lastPart;
            }

            @Override
            public int hashCode() {
                int hash = Objects.hashCode(this.content);
                hash = 31 * hash + Boolean.hashCode(this.lastPart);
                return hash;
            }

            @Override
            public String toString() {
                return "PartContent[content=" + this.content + ", lastPart=" + this.lastPart + "]";
            }
        }

    private static final class ByteQueue {
        private final byte[] buffer;
        private       int    head;
        private       int    size;

        private ByteQueue(int capacity) {
            this.buffer = new byte[Math.max(8, capacity + 2)];
        }

        private void addLast(byte value) {
            this.buffer[(this.head + this.size) % this.buffer.length] = value;
            this.size++;
        }

        private byte removeFirst() {
            byte value = this.buffer[this.head];
            this.head = (this.head + 1) % this.buffer.length;
            this.size--;
            return value;
        }

        private int size() {
            return this.size;
        }

        private void clear() {
            this.head = 0;
            this.size = 0;
        }
    }

}
