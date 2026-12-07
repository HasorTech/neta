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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.codec.http.HttpHeaderUtils;
import net.hasor.neta.codec.http.HttpHeaderValues;

/**
 * Encodes a set of {@link FileUpload} parts into a {@code multipart/form-data} request body.
 * <p>The encoder produces both a directly usable request-body byte array and the matching
 * {@code Content-Type} header value that contains the boundary.
 * <h3>Usage Example</h3>
 * <pre>
 *   MultipartEncoder encoder = new MultipartEncoder();
 *   encoder.addField("username", "alice");
 *   encoder.addFile("avatar", "photo.png", "image/png", pngBytes);
 *   byte[] body    = encoder.encode();
 *   String ctValue = encoder.contentType(); // "multipart/form-data; boundary=..."
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class MultipartEncoder {
    private static final String          CRLF  = "\r\n";
    private final        String          boundary;
    private final        Charset         charset;
    private final        List<PartEntry> parts = new ArrayList<>();

    /** Creates an encoder with a random UUID boundary and the UTF-8 charset. */
    public MultipartEncoder() {
        this(UUID.randomUUID().toString().replace("-", ""), StandardCharsets.UTF_8);
    }

    /**
     * Creates an encoder with the specified boundary and charset.
     * @param boundary the decoded RFC 2046 boundary, consisting of 1 to 70 permitted characters
     * @param charset the charset used to encode field names, filenames, and text values
     * @throws IllegalArgumentException if the boundary violates the RFC 2046 character or length limits
     */
    public MultipartEncoder(String boundary, Charset charset) {
        if (!HttpHeaderUtils.isValidMultipartBoundary(boundary)) {
            throw new IllegalArgumentException("invalid multipart boundary");
        }

        this.boundary = boundary;
        this.charset = charset;
    }

    /** Returns the boundary used by the current encoder. */
    public String boundary() {
        return boundary;
    }

    /**
     * Returns the {@code Content-Type} header value corresponding to the current multipart request body,
     * for example {@code "multipart/form-data; boundary=abc123"}.
     */
    public String contentType() {
        for (int i = 0; i < boundary.length(); i++) {
            if (!HttpHeaderUtils.isHeaderTokenCharacter(boundary.charAt(i))) {
                return HttpHeaderValues.MULTIPART_FORM_DATA + "; boundary=\"" + boundary + '"';
            }
        }
        return HttpHeaderValues.MULTIPART_FORM_DATA + "; boundary=" + boundary;
    }

    /**
     * Adds a plain-text form field.
     * @param name the field name
     * @param value the field value, encoded with the current encoder charset
     */
    public MultipartEncoder addField(String name, String value) {
        parts.add(PartEntry.forBytes(name, null, null, value.getBytes(charset)));
        return this;
    }

    /**
     * Adds a file-upload part.
     * @param fieldName the HTML form field name
     * @param filename the original filename
     * @param contentType the file MIME type
     * @param data the raw file bytes
     */
    public MultipartEncoder addFile(String fieldName, String filename, String contentType, byte[] data) {
        parts.add(PartEntry.forBytes(fieldName, filename, contentType, data));
        return this;
    }

    /**
     * Adds a {@link FileUpload} part directly.
     * The content ByteBuf is referenced directly and is not copied.
     */
    public MultipartEncoder addPart(FileUpload part) {
        parts.add(PartEntry.forBuffer(part));
        return this;
    }

    /**
     * Encodes all added parts and returns the complete multipart request body as a {@link ByteBuf}.
     * <p>This method reads part data through {@code getBuffer}, so the source buffer readerIndex is left unchanged,
     * and repeated calls produce the same result.
     * <p>The caller is responsible for releasing the returned ByteBuf.
     */
    public ByteBuf encodeToBuf() {
        // Pre-cache boundary bytes to avoid repeated getBytes() calls for every part.
        byte[] boundaryPrefixBytes = ("--" + boundary + CRLF).getBytes(StandardCharsets.US_ASCII);
        byte[] crlfBytes = CRLF.getBytes(StandardCharsets.US_ASCII);
        byte[] finalBoundaryBytes = ("--" + boundary + "--" + CRLF).getBytes(StandardCharsets.US_ASCII);

        // Estimate the total size to reduce reallocations as much as possible.
        int estimate = finalBoundaryBytes.length;

        for (PartEntry entry : parts) {
            estimate += boundaryPrefixBytes.length + 256 + entry.readableBytes() + crlfBytes.length * 2;
        }

        ByteBuf dst = ByteBufAllocator.DEFAULT.buffer(estimate);
        boolean complete = false;

        try {
            for (PartEntry entry : parts) {
                dst.writeBytes(boundaryPrefixBytes);
                StringBuilder disp = new StringBuilder("Content-Disposition: ");
                disp.append(HttpHeaderValues.FORM_DATA).append("; ");
                disp.append(HttpHeaderValues.NAME).append('=');
                appendQuoted(disp, entry.name);
                if (entry.filename != null) {
                    disp.append("; ").append(HttpHeaderValues.FILENAME).append('=');
                    appendQuoted(disp, entry.filename);
                }
                disp.append(CRLF);
                dst.writeString(disp.toString(), charset);
                if (entry.contentType != null) {
                    dst.writeString("Content-Type: " + entry.contentType + CRLF, StandardCharsets.US_ASCII);
                }
                dst.writeBytes(crlfBytes);

                // The payload remains borrowed even if encoding fails.
                entry.writeTo(dst);
                dst.writeBytes(crlfBytes);
            }

            dst.writeBytes(finalBoundaryBytes);
            dst.markWriter();
            complete = true;
            return dst;
        } finally {
            if (!complete) {
                dst.release();
            }
        }
    }

    /**
     * Encodes all added parts and returns the complete multipart request body as a byte array.
     * Repeated calls produce the same result, and the internal part list is not cleared.
     */
    public byte[] encode() {
        ByteBuf buf = encodeToBuf();
        try {
            return buf.asByteArray();
        } finally {
            buf.free();
        }
    }

    private static void appendQuoted(StringBuilder target, String value) {
        target.append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '"' || ch == '\\') {
                target.append('\\');
            }
            target.append(ch);
        }
        target.append('"');
    }

    private static void validateHeaderValue(String value) {
        if (value == null) {
            return;
        }
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if ((ch < 32 && ch != '\t') || ch == 127) {
                throw new IllegalArgumentException("invalid control character in multipart metadata");
            }
        }
    }

    /**
         * @param bytes  Bytes and data are alternative borrowed payloads. Encoding only reads them. */
        private record PartEntry(String name, String filename, String contentType, byte[] bytes, ByteBuf data) {
            private static PartEntry forBytes(String name, String filename, String contentType, byte[] bytes) {
                return new PartEntry(name, filename, contentType, bytes, null);
            }

            private static PartEntry forBuffer(FileUpload upload) {
                return new PartEntry(upload.name(), upload.filename(), upload.contentType(), null, upload.content());
            }

        private PartEntry {
            if (name == null) {
                throw new IllegalArgumentException("part name must not be null");
            }

            validateHeaderValue(name);
            validateHeaderValue(filename);
            validateHeaderValue(contentType);
        }

            private int readableBytes() {
                return this.bytes != null ? this.bytes.length : this.data.readableBytes();
            }

            private void writeTo(ByteBuf dst) {
                if (this.bytes != null) {
                    dst.writeBytes(this.bytes);
                    return;
                }

                int bodyLen = this.data.readableBytes();
                this.data.getBuffer(0, dst, bodyLen);
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof PartEntry other && Objects.equals(this.name, other.name) && Objects.equals(this.filename, other.filename) && Objects.equals(this.contentType, other.contentType) && Objects.equals(this.bytes, other.bytes) && Objects.equals(this.data, other.data);
            }

        @Override
            public String toString() {
                return "PartEntry[name=" + this.name + ", filename=" + this.filename + ", contentType=" + this.contentType + ", bytes=" + this.bytes + ", data=" + this.data + "]";
            }
        }
}
