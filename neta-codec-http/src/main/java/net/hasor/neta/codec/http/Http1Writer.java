/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.function.BiConsumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;

final class Http1Writer {
    private static final int                  TOKEN           = 1;
    private static final int                  TARGET          = 2;
    private static final int                  FIELD           = 4;
    private static final byte[]               TEXT_CLASSES    = textClasses();
    private static final byte[][]             STATUS_LINES_10 = statusLines(HttpVersion.HTTP_1_0);
    private static final byte[][]             STATUS_LINES_11 = statusLines(HttpVersion.HTTP_1_1);
    private static final ThreadLocal<Scratch> SCRATCH         = ThreadLocal.withInitial(Scratch::new);

    @FunctionalInterface
    interface FieldObserver {
        void fieldEncoded(String name, ByteBuf buffer, int offset, int length);
    }

    private static final class Scratch {
        private WriteBuffer available;

        private WriteBuffer take() {
            // A destination can run another HTTP writer before it copies these bytes.
            WriteBuffer buffer = this.available;
            this.available = null;
            return buffer != null ? buffer : new WriteBuffer();
        }
    }

    private static final class WriteBuffer implements BiConsumer<String, String> {
        private final byte[]        bytes = new byte[2048];
        private       ByteBuf       output;
        private       FieldObserver observer;

        @Override
        public void accept(String name, String value) {
            field(this.output, this.bytes, name, value, this.observer);
        }
    }

    private Http1Writer() {
    }

    static int requestLineSize(HttpRequest request) {
        if (HttpVersion.HTTP_0_9.equals(request.protocolVersion())) {
            if (!HttpMethod.GET.equals(request.method())) {
                throw new HttpProtocolStateException("HTTP/0.9 requires GET");
            }
            return size((long) request.method().name().length() + request.uri().length() + 3);
        }

        validateVersion(request.protocolVersion());
        return size((long) request.method().name().length() + request.uri().length() + 12);
    }

    static int statusLineSize(HttpResponse response) {
        validateVersion(response.protocolVersion());
        int code = response.status().code();
        if (code < 100 || code > 599) {
            throw new HttpProtocolStateException("cannot send a non-HTTP status code: " + code);
        }

        return size((long) response.status().reasonPhrase().length() + 15);
    }

    static int headersSize(HttpHeaders headers) {
        if (headers.isBad()) {
            throw new HttpProtocolStateException("cannot send bad header block");
        }

        DefaultHttpHeaders defaults = DefaultHttpHeaders.defaultHeaderBlock(headers);
        if (defaults != null) {
            return size(defaults.fieldCharactersWithOverhead(4));
        }

        long length = 0;
        for (String name : headers.headerNames()) {
            for (String value : headers.getValues(name)) {
                length += (long) name.length() + value.length() + 4;
            }
        }
        return size(length);
    }

    static int size(long length) {
        if (length < 0 || length > Integer.MAX_VALUE) {
            throw new HttpProtocolStateException("HTTP metadata exceeds buffer capacity");
        }
        return (int) length;
    }

    static void requestLine(ByteBuf buffer, HttpRequest request) {
        Scratch local = SCRATCH.get();
        WriteBuffer lease = local.take();
        byte[] scratch = lease.bytes;

        try {
            String method = request.method().name();
            String target = request.uri();
            HttpVersion protocol = request.protocolVersion();
            boolean versioned = !HttpVersion.HTTP_0_9.equals(protocol);
            String version = versioned ? protocol.text() : "";
            int targetLength = target != null ? target.length() : 0;
            long length = (long) method.length() + targetLength + (versioned ? version.length() + 1 : 0) + 3;
            if (targetLength > 0 && length <= scratch.length && length <= buffer.writableBytes()) {
                int targetOffset = method.length() + 1;
                encode(scratch, 0, method, 0, method.length(), TOKEN);
                scratch[targetOffset - 1] = ' ';
                encode(scratch, targetOffset, target, 0, targetLength, TARGET);
                int end = targetOffset + targetLength;
                if (versioned) {
                    scratch[end++] = ' ';
                    encode(scratch, end, version, 0, version.length(), TARGET);
                    end += version.length();
                }
                scratch[end++] = '\r';
                scratch[end++] = '\n';

                int targetStart = buffer.writerIndex() - buffer.readerIndex() + targetOffset;
                writeBytes(buffer, scratch, end);
                buffer.markWriter();
                HttpUriUtils.validateHttp1RequestTarget(buffer, targetStart, targetLength, request.method());
                return;
            }

            write(buffer, scratch, method, TOKEN);
            buffer.writeByte((byte) ' ');
            int targetStart = buffer.writerIndex() - buffer.readerIndex();
            write(buffer, scratch, target, TARGET);
            buffer.markWriter();
            HttpUriUtils.validateHttp1RequestTarget(buffer, targetStart, target.length(), request.method());
            if (!HttpVersion.HTTP_0_9.equals(request.protocolVersion())) {
                buffer.writeByte((byte) ' ');
                write(buffer, scratch, request.protocolVersion().text(), TARGET);
            }
            crlf(buffer);
        } finally {
            local.available = lease;
        }
    }

    static void statusLine(ByteBuf buffer, HttpResponse response, boolean standardOutput) {
        Scratch local = SCRATCH.get();
        WriteBuffer lease = local.take();
        byte[] scratch = lease.bytes;

        try {
            // Use the cached status line only with the standard output syntax.
            if (standardOutput &&
                    // Full responses can override the default status line.
                    (response.getClass() == DefaultHttpResponse.class || response.getClass() == DefaultFullHttpResponse.class && ((DefaultFullHttpResponse) response).hasDefaultStatusLine())) {
                HttpVersion protocol = response.protocolVersion();
                String version = protocol.text();
                HttpStatus status = response.status();
                int statusCode = status.code();
                if (status == HttpStatus.registeredStatus(statusCode)) {
                    byte[] line = protocol == HttpVersion.HTTP_1_1 ? STATUS_LINES_11[statusCode] : protocol == HttpVersion.HTTP_1_0 ? STATUS_LINES_10[statusCode] : null;
                    if (line != null && line.length <= buffer.writableBytes()) {
                        // A custom destination can inspect or modify its input. Keep the shared bytes private.
                        System.arraycopy(line, 0, scratch, 0, line.length);
                        writeBytes(buffer, scratch, line.length);
                        return;
                    }
                }
                String code = status.codeAsString();
                String reason = status.reasonPhrase();
                long length = (long) version.length() + code.length() + reason.length() + 4;
                if (length <= scratch.length && length <= buffer.writableBytes()) {
                    int codeAt = version.length() + 1;
                    int reasonAt = codeAt + code.length() + 1;
                    encode(scratch, 0, version, 0, version.length(), TARGET);
                    scratch[codeAt - 1] = ' ';
                    encode(scratch, codeAt, code, 0, code.length(), TOKEN);
                    scratch[reasonAt - 1] = ' ';
                    encode(scratch, reasonAt, reason, 0, reason.length(), FIELD);
                    scratch[(int) length - 2] = '\r';
                    scratch[(int) length - 1] = '\n';
                    writeBytes(buffer, scratch, (int) length);
                    return;
                }
            }

            write(buffer, scratch, response.protocolVersion().text(), TARGET);
            buffer.writeByte((byte) ' ');
            write(buffer, scratch, response.status().codeAsString(), TOKEN);
            buffer.writeByte((byte) ' ');
            write(buffer, scratch, response.status().reasonPhrase(), FIELD);
            crlf(buffer);
        } finally {
            local.available = lease;
        }
    }

    private static byte[][] statusLines(HttpVersion version) {
        byte[][] lines = new byte[600][];
        for (int code = 100; code < lines.length; code++) {
            HttpStatus status = HttpStatus.registeredStatus(code);
            if (status != null) {
                String line = version.text() + " " + status.codeAsString() + " " + status.reasonPhrase() + "\r\n";
                lines[code] = line.getBytes(StandardCharsets.ISO_8859_1);
            }
        }
        return lines;
    }

    static void headers(ByteBuf buffer, HttpHeaders headers, FieldObserver observer) {
        Scratch local = SCRATCH.get();
        WriteBuffer lease = local.take();
        lease.output = buffer;
        lease.observer = observer;

        try {
            DefaultHttpHeaders defaults = DefaultHttpHeaders.defaultHeaderBlock(headers);
            if (defaults != null) {
                defaults.forEachWireField(lease);
            } else {
                for (String name : headers.headerNames()) {
                    for (String value : headers.getValues(name)) {
                        lease.accept(name, value);
                    }
                }
            }
        } finally {
            lease.output = null;
            lease.observer = null;
            local.available = lease;
        }
    }

    static void chunkSize(ByteBuf buffer, int value) {
        Scratch local = SCRATCH.get();
        WriteBuffer lease = local.take();
        byte[] scratch = lease.bytes;

        try {
            int index = 15;
            do {
                int digit = value & 0xF;
                scratch[index--] = (byte) (digit < 10 ? '0' + digit : 'a' + digit - 10);
                value >>>= 4;
            } while (value != 0);
            if (buffer.writeBytes(scratch, index + 1, 15 - index) != 15 - index) {
                throw new HttpProtocolStateException("HTTP chunk prefix buffer exhausted");
            }
        } finally {
            local.available = lease;
        }
    }

    private static void field(ByteBuf buffer, byte[] scratch, String name, String value, FieldObserver observer) {
        if (StringUtils.isNotEmpty(name) && value != null) {
            long fieldLength = (long) name.length() + value.length() + 4;
            if (fieldLength <= scratch.length && fieldLength <= buffer.writableBytes()) {
                int valueIndex = name.length() + 2;
                int start = buffer.writerIndex() - buffer.readerIndex() + valueIndex;
                encode(scratch, 0, name, 0, name.length(), TOKEN);
                scratch[valueIndex - 2] = ':';
                scratch[valueIndex - 1] = ' ';
                encode(scratch, valueIndex, value, 0, value.length(), FIELD);
                int end = valueIndex + value.length();
                scratch[end] = '\r';
                scratch[end + 1] = '\n';
                writeBytes(buffer, scratch, end + 2);
                if (observer != null) {
                    observer.fieldEncoded(name, buffer, start, value.length());
                }
                return;
            }
        }

        write(buffer, scratch, name, TOKEN);
        buffer.writeByte((byte) ':');
        buffer.writeByte((byte) ' ');
        int start = buffer.writerIndex() - buffer.readerIndex();
        write(buffer, scratch, value, FIELD);
        if (observer != null) {
            observer.fieldEncoded(name, buffer, start, value.length());
        }
        crlf(buffer);
    }

    private static void validateVersion(HttpVersion version) {
        if (!HttpVersion.HTTP_1_0.equals(version) && !HttpVersion.HTTP_1_1.equals(version)) {
            throw new HttpProtocolStateException("HTTP/1 encoder requires HTTP/1.0 or HTTP/1.1");
        }
    }

    private static void write(ByteBuf buffer, byte[] scratch, String value, int syntax) {
        if (value == null || syntax != FIELD && StringUtils.isEmpty(value)) {
            throw new HttpProtocolStateException("empty HTTP token or target");
        }
        for (int offset = 0; offset < value.length(); ) {
            int count = Math.min(scratch.length, value.length() - offset);
            encode(scratch, 0, value, offset, count, syntax);
            writeBytes(buffer, scratch, count);
            offset += count;
        }
    }

    // Each bit is the HTTP wire grammar in which this octet is legal.
    private static byte[] textClasses() {
        byte[] classes = new byte[256];
        for (int ch = 0; ch < classes.length; ch++) {
            // ASCII letters and digits.
            if (ch >= '0' && ch <= '9' || ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' ||
                    // Additional token characters.
                    "!#$%&'*+-.^_`|~".indexOf(ch) >= 0) {
                classes[ch] |= TOKEN;
            }
            if (ch > 32 && ch < 127) {
                classes[ch] |= TARGET;
            }
            if (ch == '\t' || ch >= 32 && ch != 127) {
                classes[ch] |= FIELD;
            }
        }

        return classes;
    }

    private static void encode(byte[] scratch, int scratchOffset, String value, int valueOffset, int count, int syntax) {
        for (int i = 0; i < count; i++) {
            char ch = value.charAt(valueOffset + i);
            if (ch >= TEXT_CLASSES.length || (TEXT_CLASSES[ch] & syntax) == 0) {
                throw new HttpProtocolStateException("invalid HTTP text character: " + (int) ch);
            }

            scratch[scratchOffset + i] = (byte) ch;
        }
    }

    private static void writeBytes(ByteBuf buffer, byte[] scratch, int count) {
        if (buffer.writeBytes(scratch, 0, count) != count) {
            throw new HttpProtocolStateException("HTTP metadata buffer exhausted");
        }
    }

    private static void crlf(ByteBuf buffer) {
        buffer.writeByte((byte) '\r');
        buffer.writeByte((byte) '\n');
    }
}
