/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.SoSndException;

/** Carries a client's early write across handshake completion and flow-control retries. */
final class QuicClientEarlyOutput {
    private final QuicChannelAsync connection;
    private       QuicStreamState  earlyStream;
    private       boolean          earlyWritePending;
    private       boolean          finAfterEarlyWrite;

    QuicClientEarlyOutput(QuicChannelAsync connection) {
        this.connection = connection;
    }

    void reserve(QuicStreamState stream, boolean pending) {
        this.earlyStream = stream;
        this.earlyWritePending = pending;
    }

    boolean blocksWrite(QuicStreamState stream, byte[] data) {
        return this.earlyWritePending && stream == this.earlyStream && data != connection.getHandshake().earlyWrite.payload;
    }

    boolean deferFin(QuicStreamState stream) {
        if (!this.earlyWritePending || stream != this.earlyStream) {
            return false;
        }
        this.finAfterEarlyWrite = true;
        return true;
    }

    void publish(QuicChannel applicationChannel) {
        QuicEarlyData write = connection.getHandshake().earlyWrite;
        if (write == null) {
            return;
        }
        try {
            if (!connection.getHandshake().isSslEnabled()) {
                throw new IllegalStateException("Early data requires encrypted QUIC");
            }
            if (write.mode == QuicEarlyData.Mode.DATAGRAM) {
                if (!connection.getHandshake().earlyWriteCompleted()) {
                    applicationChannel.openDatagramChannel().onFinal(opened -> {
                        if (opened.isCancelled() || opened.getCause() != null) {
                            reportEarlyFailure(opened.getCause());
                            return;
                        }
                        opened.getResult().sendEarlyPayload(write.payload).onFailed(failed -> reportEarlyFailure(failed.getCause()));
                    });
                }
                return;
            }
            if (this.earlyStream == null) {
                throw new IllegalStateException("Peer did not permit the configured early stream");
            }
            if (connection.isStreamChannelMode() && connection.initializeRegisteredStream(this.earlyStream) == null) {
                throw new IllegalStateException("Could not initialize early stream channel");
            }
            if (this.earlyWritePending) {
                new QuicCreditWriteTask() {
                    private       int                          offset = connection.getHandshake().acceptedEarlyBytes();
                    private final QuicChannelAsync.PacingRetry pacing = new QuicChannelAsync.PacingRetry();

                    @Override
                    protected void doWork(int retry) {
                        try {
                            flushWrite();
                        } catch (Exception failure) {
                            failedTask(failure);
                        }
                    }

                    private void flushWrite() throws Exception {
                        this.pacing.offeredBytes = write.payload.length - this.offset;
                        int sent = connection.sendStreamBytes(applicationChannel, write.streamId(), write.payload, this.offset, write.payload.length - this.offset, write.fin, this.pacing);
                        if (sent == QuicChannelAsync.FLOW_BLOCKED) {
                            awaitCredit(connection, write.streamId(), connection::isOpen);
                        } else if (sent < 0) {
                            delayTask(this.pacing.delayNanos > 0 ? this.pacing.retryNanos() : 1_000_000, TimeUnit.NANOSECONDS);
                        } else if ((this.offset += sent) < write.payload.length) {
                            continueTask();
                        } else {
                            finishTask();
                        }
                    }
                }.submit(connection.getContext(), connection, result -> {
                    boolean finish;
                    synchronized (connection) {
                        this.earlyWritePending = false;
                        finish = this.finAfterEarlyWrite;
                    }
                    if (result.isCancelled() || result.getCause() != null) {
                        reportEarlyFailure(result.getCause());
                    } else if (finish) {
                        Exception failure = connection.sendStreamFin(write.streamId());
                        if (failure != null) {
                            reportEarlyFailure(failure);
                        }
                    }
                });
            }
        } catch (Exception failure) {
            reportEarlyFailure(failure);
        }
    }

    private void reportEarlyFailure(Throwable failure) {
        connection.getContext().notifySndChannelException(connection.getChannelId(), false, new SoSndException("QUIC early write failed", failure));
    }
}
