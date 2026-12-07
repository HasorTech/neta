/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.SoContextService;

/** Retains the write cursor while the connection waits for peer flow credit. */
abstract class QuicCreditWriteTask extends DefaultSoTask {
    private Future<Void> parked;

    final void awaitCredit(QuicChannelAsync connection, long streamId, BooleanSupplier open) {
        this.parked = connection.awaitStreamCredit(streamId);
        if (this.parked == null) {
            continueTask();
            return;
        }
        // A local close may race the registration. Remove the waiter after registration as well.
        if (!open.getAsBoolean()) {
            connection.wakeClosedStreamWriter(streamId);
        }
        finishTask();
    }

    final <T> void submit(SoContextService context, T owner, Consumer<Future<T>> finished) {
        context.submitSoTask(this, owner).onFinal(submission -> {
            Future<Void> waiting = this.parked;
            this.parked = null;
            if (submission.getCause() != null || submission.isCancelled()) {
                if (waiting != null) {
                    waiting.cancel(false);
                }
                finished.accept(submission);
            } else if (waiting == null) {
                finished.accept(submission);
            } else {
                waiting.onFinal(signal -> submit(context, owner, finished));
            }
        });
    }
}
