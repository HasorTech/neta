/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client.internal;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SimpleTask;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.codec.http.HttpContext;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpResponse;
import net.hasor.neta.codec.http.HttpResponseAggregator;
import net.hasor.neta.codec.ssl.SslContext;

/** Holds HTTP/1 request objects outside the outbound pipeline until the preceding part is sent. */
public final class Http1Upload {
    private final    CompletableFuture<Void> completion = new CompletableFuture<>();
    private          RequestBatch            source;
    private volatile NetChannel              channel;
    private volatile boolean                 stopped;

    public CompletableFuture<Void> send(NetChannel channel, RequestBatch batch) {
        synchronized (this) {
            if (!this.stopped) {
                this.channel = channel;
                this.source = batch;
            }
        }
        if (this.channel == null) {
            batch.release();
        } else {
            this.sendNext();
        }
        return this.completion;
    }

    public HttpResponseAggregator responseAggregator(int maxContentLength) {
        return new HttpResponseAggregator(maxContentLength) {
            @Override
            protected void onHeadersClosed(ProtoContext context, HttpResponse response, HttpHeaders headers, long contentLength) {
                if (response.status().code() < 400) {
                    return;
                }

                HttpContext http = context.context(HttpContext.class);
                if (http != null && http.isClosingAfterResponse()) {
                    Http1Upload.this.stop((NetChannel) context.getChannel());
                }
            }
        };
    }

    private void stop(NetChannel channel) {
        RequestBatch abandoned;
        synchronized (this) {
            if (this.stopped || this.source == null) {
                return;
            }
            abandoned = this.stopAndTakeSource();
        }

        // TLS before 1.3 can discard the rest of the response when the peer receives our alert.
        if (channel.findProtoContext(SslContext.class) == null) {
            channel.shutdownOutput();
        }
        this.completion.complete(null);
        this.release(abandoned);
    }

    boolean sentNormally() {
        return this.completion.isDone() && !this.completion.isCompletedExceptionally();
    }

    public boolean closeAfterSending(Runnable gracefulClose, Runnable abortiveClose) {
        if (this.channel == null) {
            return false;
        }
        this.completion.whenComplete((ignored, failure) -> {
            // Shutdown already closes owned channels if the executor no longer accepts work.
            SoContextService context = (SoContextService) this.channel.getContext();
            context.submitSoTask(new SimpleTask(failure == null ? gracefulClose : abortiveClose), null);
        });
        return true;
    }

    public void cancel() {
        this.fail(new CancellationException());
    }

    /** Reports whether this failure won against a completed or rejected upload. */
    public boolean fail(Throwable failure) {
        RequestBatch abandoned;
        synchronized (this) {
            if (this.stopped) {
                return false;
            }
            abandoned = this.stopAndTakeSource();
        }

        this.release(abandoned);
        this.completion.completeExceptionally(failure);
        return true;
    }

    private void finish() {
        synchronized (this) {
            if (this.stopped) {
                return;
            }
            this.stopAndTakeSource();
        }
        this.completion.complete(null);
    }

    private RequestBatch stopAndTakeSource() {
        this.stopped = true;
        RequestBatch abandoned = this.source;
        this.source = null;
        return abandoned;
    }

    private void release(RequestBatch abandoned) {
        if (abandoned == null) {
            return;
        }

        // A rejected cleanup task can be reported inline under a future or channel monitor.
        this.schedule(abandoned::release, failure -> CompletableFuture.runAsync(abandoned::release));
    }

    private void sendNext() {
        try {
            RequestBatch next;
            RequestBatch current;
            synchronized (this) {
                if (this.stopped) {
                    return;
                }
                current = this.source;
                next = current.takeHttp1Part(() -> this.stopped);
            }
            if (next == null) {
                this.finish();
                return;
            }

            next.send(this.channel).onCompleted(done -> {
                if (this.stopped) {
                    return;
                }
                if (current.isEmpty()) {
                    this.finish();
                    return;
                }

                // Continue outside transport or protocol callbacks, including synchronous completions.
                this.schedule(this::sendNext, this::fail);
            }).onFailed(done -> this.fail(done.getCause()));
        } catch (Throwable failure) {
            this.fail(failure);
        }
    }

    private void schedule(Runnable action, Consumer<Throwable> failed) {
        try {
            SoContextService context = (SoContextService) this.channel.getContext();
            context.submitSoTask(new SimpleTask(action), this.channel).onFailed(task -> failed.accept(task.getCause()));
        } catch (Throwable failure) {
            failed.accept(failure);
        }
    }

}
