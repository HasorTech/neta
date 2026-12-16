/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.routing;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.HttpHeaderTooLargeException;
import net.hasor.neta.codec.http.HttpInitialLineTooLongException;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.h2.Http2ConnectionPreface;

/**
 * Bounded incremental cleartext prefix decoder, installed before {@link HttpAggregatorRoute}.
 * Complete first packets are transferred unchanged; only a fragmented routing prefix is copied.
 * After the first prefix, all input is passed through without inspection. Use one instance per
 * connection and the same size limits as the HTTP/1 decoder in the selected branch.
 */
public class HttpRouteDecoder implements ProtoHandler<ByteBuf, ByteBuf> {
    private static final DateTimeFormatter     DATE_FORMAT = //
            DateTimeFormatter.ofPattern("EEE, dd MMM uuuu HH:mm:ss 'GMT'", Locale.US).withZone(ZoneOffset.UTC);
    private final        int                   maxInitialLineLength;
    private final        int                   maxHeaderSize;
    private final        int                   maxCapacity;
    private              ByteBuf               pending;
    private              int                   prefix;
    private              int                   prefixLength;
    private              int                   prefaceBytes;
    private              long                  lineLength;
    private              long                  headerSize;
    private              int                   spaces;
    private              boolean               initialLine = true;
    private              boolean               previousCr;
    private              boolean               ready;
    private              boolean               inputClosing;
    private              boolean               failed;
    private              HttpProtocolException rejection;

    /** TLS has already selected the protocol through ALPN. */
    protected void skipProbe() {
        this.ready = true;
    }

    public HttpRouteDecoder() {
        this(8192, 8192);
    }

    public HttpRouteDecoder(int maxInitialLineLength, int maxHeaderSize) {
        if (maxInitialLineLength <= 0 || maxHeaderSize <= 0) {
            throw new IllegalArgumentException("HTTP routing limits must be positive");
        }

        this.maxInitialLineLength = maxInitialLineLength;
        this.maxHeaderSize = maxHeaderSize;
        long maxHttp1Capacity = Math.min(Integer.MAX_VALUE, (long) maxInitialLineLength + 2 + maxHeaderSize);
        this.maxCapacity = (int) Math.max(Http2ConnectionPreface.CLIENT.length(), maxHttp1Capacity);
    }

    private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        if (failed) {
            src.skipMessage(src.queueSize());
            return ProtoStatus.Next;
        }
        try {
            while (dst.hasSlot()) {
                if (ready && pending != null) {
                    ByteBuf output = pending;
                    pending = null;
                    offer(dst, output);
                    continue;
                }
                if (!src.hasMore()) {
                    break;
                }

                ByteBuf input = src.peekMessage();
                if (input == null || input.readableBytes() == 0) {
                    src.skipMessage(1);
                    continue;
                }
                if (ready) {
                    offer(dst, src.takeMessage());
                    continue;
                }

                int consumed = 0;
                while (consumed < input.readableBytes() && !ready) {
                    inspect(input.getUInt8(consumed++));
                }
                if (ready && pending == null) {
                    offer(dst, src.takeMessage());
                } else {
                    append(input, consumed);
                    if (input.readableBytes() == 0) {
                        src.skipMessage(1);
                    }
                }
            }
            return ProtoStatus.Next;
        } catch (Throwable error) {
            if (error instanceof HttpInitialLineTooLongException overflow) {
                error = overflow.classifyRequestLine(pending, src.peekMessage());
            }

            failed = true;
            releasePending();
            if (error instanceof HttpProtocolException) {
                rejection = (HttpProtocolException) error;
            }
            throw error;
        }
    }

    private void inspect(int value) {
        if (prefaceBytes < 0) {
            inspectHttp1(value);
            return;
        }

        String preface = Http2ConnectionPreface.CLIENT;
        if (value == preface.charAt(prefaceBytes)) {
            ready = ++prefaceBytes == preface.length();
            return;
        }

        // Apply the HTTP/1 limits to the bytes held while the HTTP/2 preface was still possible.
        int matched = prefaceBytes;
        prefaceBytes = -1;
        for (int i = 0; i < matched && !ready; i++) {
            inspectHttp1(preface.charAt(i));
        }
        if (!ready) {
            inspectHttp1(value);
        }
    }

    private void inspectHttp1(int value) {
        if (prefixLength < 4) {
            prefix = (prefix << 8) | value;
            prefixLength++;
            if (prefixLength == 4 && ((prefix >>> 24) < 'A' || (prefix >>> 24) > 'Z')) {
                ready = true;
                return;
            }
        }
        if (!initialLine && ++headerSize > maxHeaderSize) {
            throw new HttpHeaderTooLargeException("HTTP routing header exceeds limit", maxHeaderSize, headerSize);
        }

        if (value == '\n') {
            long contentLength = lineLength - (previousCr ? 1 : 0);
            if (initialLine) {
                checkInitialLength(contentLength);
                ready = prefix == 0x47455420 && spaces == 1;
                initialLine = false;
            } else if (contentLength == 0) {
                ready = true;
            }
            lineLength = 0;
            previousCr = false;
        } else {
            lineLength++;
            previousCr = value == '\r';
            if (initialLine) {
                if (value == ' ' && spaces < 2) {
                    spaces++;
                }
                if (prefixLength == 4) {
                    checkInitialLength(lineLength - (previousCr ? 1 : 0));
                }
            }
        }
    }

    private void checkInitialLength(long length) {
        if (length > maxInitialLineLength) {
            throw new HttpInitialLineTooLongException("HTTP routing initial line exceeds limit", maxInitialLineLength, length);
        }
    }

    private void append(ByteBuf input, int length) {
        int count = pending == null ? 0 : pending.readableBytes();
        long required = (long) count + length;
        if (required > maxCapacity) {
            throw new HttpProtocolException("HTTP routing prefix exceeds buffer limit");
        }

        if (pending == null || pending.writableBytes() < length) {
            long grown = pending == null ? 64 : (long) pending.capacity() * 2;
            ByteBuf replacement = ByteBuf.wrap(new byte[(int) Math.min(maxCapacity, Math.max(required, grown))], true);

            try {
                if (pending != null) {
                    replacement.writeBuffer(pending, count);
                }
            } catch (RuntimeException | Error error) {
                replacement.release();
                throw error;
            }
            releasePending();
            pending = replacement;
        }
        pending.writeBuffer(input, length);
        pending.markWriter();
    }

    private static void offer(ProtoSndQueue<ByteBuf> dst, ByteBuf output) throws ProtoFullException {
        if (!dst.offerMessage(output)) {
            output.release();
            throw ProtoFullException.INSTANCE;
        }
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputClosing = true;
            return false;
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        if (!this.inputClosing) {
            return this.processMessage(context, src, dst);
        }

        processMessage(context, src, dst);
        if (src.hasMore() || ready && pending != null) {
            return ProtoStatus.Next;
        }
        if (!ready && (prefixLength != 0 || prefaceBytes > 0)) {
            failed = true;
            releasePending();
            rejection = new HttpProtocolException("Incomplete HTTP routing prefix at end of input");
            throw rejection;
        }

        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        return ProtoStatus.Next;
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) throws Throwable {
        if (rejection != null && error == rejection) {
            HttpProtocolException failure = rejection;
            rejection = null;
            holder.clear();
            // No HTTP branch exists yet. Emit only this probe's terminal rejection, never a downstream error.
            String response = "HTTP/1.1 " + failure.status().code() + " " + failure.status().reasonPhrase() + "\r\n" + "Date: " + DATE_FORMAT.format(Instant.now()) + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            context.sendEncoded(ByteBuf.wrap(response.getBytes(StandardCharsets.US_ASCII))).onFinal(sent -> {
                if (sent.getCause() == null) {
                    context.getChannel().close();
                } else {
                    context.getChannel().closeNow();
                }
            });
            return ProtoStatus.Stop;
        }

        if (!(error instanceof SoReadTimeoutException) && (!ready || failed)) {
            failed = true;
            releasePending();
            context.getChannel().close();
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        failed = true;
        rejection = null;
        releasePending();
    }

    private void releasePending() {
        if (pending != null) {
            pending.release();
            pending = null;
        }
    }
}
