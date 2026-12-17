/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.SocketAddress;
import java.nio.channels.CompletionHandler;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoConnectException;
import net.hasor.neta.channel.SoContextService;

/**
 * Completion handler for TCP client connection completion.
 * <p>When the connection succeeds, it initializes the channel, starts the read flow, and completes
 * the future. When the connection fails, it notifies the context and marks the future as failed.
 * <p><b>Connect-completion flow:</b>
 * <pre>
 *   AsynchronousSocketChannel.connect(...)
 *                    ▼
 *          completed(result, ctx)
 *       ┌────────────┼───────────────────────────────┐
 *       ▼            ▼                               ▼
 *   context closed   read local/remote addresses     initChannel(...)
 *       └── fail and close channel                    ├── start transport reading
 *                    ▼                                └── future.completed(channel)
 *             exception during initialization
 *                    └── failed(e, ctx)
 *                           ├── notifyConnectChannelException(...)
 *                           └── future.failed(e)
 * </pre>
 * <p><b>Failure handling:</b> when the connection fails, it is normalized as a connection
 * exception, reported to the context, and the corresponding future is completed with failure.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
class TcpConnectCompletionHandler implements CompletionHandler<Void, SoContextService> {
    private static final Logger             logger   = Logger.getLogger(TcpConnectCompletionHandler.class);
    private              TcpChannel         channel;
    private final        TcpAsyncChannel    asyncChannel;
    private final        ProtoInitializer   initializer;
    private final        Future<NetChannel> future;
    private final        AtomicBoolean      finished = new AtomicBoolean();

    /**
     * Create a connect-completion handler.
     * @param asyncChannel the underlying asynchronous channel
     * @param initializer the protocol initializer to run after connecting
     * @param future the future used to return the connection result
     */
    TcpConnectCompletionHandler(TcpAsyncChannel asyncChannel, ProtoInitializer initializer, Future<NetChannel> future) {
        this.asyncChannel = asyncChannel;
        this.initializer = initializer;
        this.future = future;
    }

    /**
     * Initialize the channel and start the read loop after the connection succeeds.
     * @param result the connection result
     * @param context the runtime context
     */
    @Override
    public void completed(Void result, SoContextService context) {
        if (!this.finished.compareAndSet(false, true)) {
            return;
        }
        try {
            this.completeConnection(context);
        } finally {
            this.asyncChannel.connectFinished();
        }
    }

    private void completeConnection(SoContextService context) {
        if (this.future.isDone()) {
            IOUtils.closeQuietly(this.asyncChannel);
            return;
        }
        if (context.isClose()) {
            this.failConnection(new SoConnectException("context is closed"), context);
            return;
        }

        try {
            this.channel = this.asyncChannel.newChannel(null, this.initializer);
            if (this.future.isDone()) {
                this.channel.closeNow();
                return;
            }

            SocketAddress localAddress = this.asyncChannel.getLocalAddress();
            SocketAddress remoteAddress = this.asyncChannel.getRemoteAddress();
            logger.info("connected(" + this.channel.getChannelId() + ") L:" + localAddress + " -> R:" + remoteAddress);

            // Initialize the channel.
            ((SoContextService) this.channel.getContext()).initChannel(this.channel, true);
            if (this.channel.isClose()) {
                throw new SoConnectException("channel closed during connection initialization");
            }

            // Start the read flow.
            this.asyncChannel.startReading();

            if (!this.future.completed(this.channel)) {
                this.channel.closeNow();
            }
        } catch (Throwable e) {
            logger.error("ERROR: Connect finish, but onActive failed.");
            this.failConnection(e, context);
        }
    }

    /**
     * Report the exception and finish the future when the connection fails.
     * @param e the failure cause
     * @param context the runtime context
     */
    @Override
    public void failed(Throwable e, SoContextService context) {
        if (!this.finished.compareAndSet(false, true)) {
            return;
        }
        try {
            this.failConnection(e, context);
        } finally {
            this.asyncChannel.connectFinished();
        }
    }

    private void failConnection(Throwable e, SoContextService context) {
        logger.error("ERROR: Connect failed remote=" + this.asyncChannel.getRemoteAddress() + ", cause=" + e);
        SoConnectException ee = e instanceof SoConnectException ? (SoConnectException) e : new SoConnectException(e.getMessage(), e);
        try {
            if (this.channel != null && context.findChannel(this.channel.getChannelId()) == this.channel) {
                context.notifyConnectChannelException(this.channel.getChannelId(), true, ee);
            }
        } finally {
            try {
                // A failed connect or rolled-back initializer is not in the context's registry.
                if (this.channel != null) {
                    this.channel.closeNow();
                } else {
                    IOUtils.closeQuietly(this.asyncChannel);
                }
            } finally {
                this.future.failed(e);
            }
        }
    }
}
