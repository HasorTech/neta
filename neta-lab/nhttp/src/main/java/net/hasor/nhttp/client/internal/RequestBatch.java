/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoUtils;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;

/** Owns a request until its protocol objects are handed to the channel pipeline. */
public final class RequestBatch implements Release {
    /** Transfers batches in order and passes through individual HTTP objects. */
    public static final ProtoHandler<Object, HttpObject> ENCODER = (context, src, dst) -> {
        while (src.hasMore()) {
            Object message = src.peekMessage();
            if (message instanceof RequestBatch batch) {
                if (!batch.drainTo(dst)) {
                    break;
                }
                src.skipMessage(1);
            } else {
                if (!dst.hasSlot() || !dst.offerMessage((HttpObject) message)) {
                    break;
                }
                src.takeMessage();
            }
        }
        return ProtoStatus.Next;
    };

    private static final int             HTTP1_UPLOAD_BYTES   = 16 * 1024;
    private static final int             HTTP1_UPLOAD_OBJECTS = 8;
    private final        HttpObject[]    objects;
    private final        BooleanSupplier stopped;
    private              int             cursor;
    private              int             contentOffset;
    private              boolean         claimed;

    /** Takes ownership of the objects and clears their array slots as they leave the batch. */
    public RequestBatch(HttpObject[] objects) {
        this(objects, null);
    }

    RequestBatch(HttpObject[] objects, BooleanSupplier stopped) {
        this.objects = objects;
        this.stopped = stopped;
    }

    void assignStreamId(long streamId) {
        for (HttpObject object : this.objects) {
            object.streamId(streamId);
        }
    }

    public synchronized boolean isEmpty() {
        return this.cursor == this.objects.length;
    }

    public synchronized RequestBatch takeHttp1Part(BooleanSupplier stopped) {
        if (this.isEmpty()) {
            return null;
        }

        List<HttpObject> part = new ArrayList<>(HTTP1_UPLOAD_OBJECTS);
        int remaining = HTTP1_UPLOAD_BYTES;
        try {
            while (!this.isEmpty() && part.size() < HTTP1_UPLOAD_OBJECTS && remaining > 0) {
                HttpObject object = this.objects[this.cursor];
                if (object instanceof HttpContent content) {
                    ByteBuf buffer = content.content();
                    int length = buffer.readableBytes() - this.contentOffset;
                    int size = Math.min(length, remaining);
                    remaining -= size;
                    if (this.contentOffset != 0 || size != length) {
                        ByteBuf slice = buffer.slice(this.contentOffset, size);
                        boolean end = size == length;
                        part.add(end && content instanceof LastHttpContent ? new DefaultLastHttpContent(slice) : new DefaultHttpContent(slice));
                        this.contentOffset += size;
                        if (end) {
                            this.objects[this.cursor++] = null;
                            this.contentOffset = 0;
                            object.release();
                        }
                        continue;
                    }
                }

                part.add(object);
                this.objects[this.cursor++] = null;
            }
            return new RequestBatch(part.toArray(new HttpObject[0]), stopped);
        } catch (RuntimeException | Error failure) {
            part.forEach(SoUtils::release);
            throw failure;
        }
    }

    /** Sends the batch and releases it if the channel fails before claiming it. */
    public Future<?> send(NetChannel channel) {
        try {
            return channel.sendData(this).onFinal(done -> {
                if (done.isCancelled() || done.getCause() != null) {
                    this.releaseIfUnclaimed();
                }
            });
        } catch (RuntimeException | Error e) {
            this.releaseIfUnclaimed();
            throw e;
        }
    }

    // Admission failure and pipeline cleanup may race; transferred slots never belong to us again.
    private synchronized boolean drainTo(ProtoSndQueue<HttpObject> dst) {
        this.claimed = true;
        if (this.stopped != null && this.stopped.getAsBoolean()) {
            this.release();
            return true;
        }
        while (this.cursor < this.objects.length && dst.hasSlot()) {
            if (!dst.offerMessage(this.objects[this.cursor])) {
                return false;
            }
            this.objects[this.cursor++] = null;
        }

        return this.cursor == this.objects.length;
    }

    /** Releases the batch only while the caller still owns it. */
    public synchronized void releaseIfUnclaimed() {
        if (!this.claimed) {
            this.release();
        }
    }

    @Override
    public synchronized void release() {
        while (this.cursor < this.objects.length) {
            HttpObject object = this.objects[this.cursor];
            this.objects[this.cursor++] = null;
            SoUtils.release(object);
        }
    }
}
