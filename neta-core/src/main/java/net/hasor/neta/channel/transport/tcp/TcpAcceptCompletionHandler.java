/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.SocketAddress;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.channels.CompletionHandler;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;

/**
 * Completion handler for accepting inbound TCP connections.
 * <p>This handler creates a new {@link TcpChannel} for each accepted socket, applies configuration,
 * and then starts the read flow.
 * <p><b>Accept flow:</b>
 * <pre>
 *   AsynchronousServerSocketChannel.accept(...)
 *                    ▼
 *      completed(acceptedSocket, ctx)
 *       ┌────────────┼──────────────────────┐
 *       ▼            ▼                      ▼
 *   listen closed   re-arm next accept    listen suspended
 *       │                                   │
 *       └── close socket and return         └── close socket and return
 *           acceptChannel(...) validation
 *          ┌─────────┴─────────┐
 *          ▼                   ▼
 *        reject              allow
 *          │                   ├── configure socket options
 *          │                   ├── create TcpAsyncChannel
 *          │                   ├── create TcpChannel
 *          │                   ├── initChannel(...)
 *          │                   └── start transport reading
 *          └── close socket and return
 * </pre>
 * <p><b>Failure handling:</b> if accept fails or channel initialization throws an exception, the
 * handler logs the error and closes either the socket or the listener depending on the scenario.
 * @author 赵永春 (zyc@hasor.net)
 * @version 2025-08-06
 */
class TcpAcceptCompletionHandler implements CompletionHandler<AsynchronousSocketChannel, SoContext> {
    private static final Logger                logger = Logger.getLogger(TcpAcceptCompletionHandler.class);
    private final        NetListen             forListen;
    private final        TcpAsyncServerChannel channel;
    private final        TcpSoConfig           soConfig;

    /**
     * Create an accept-completion handler.
     * @param forListen the source listener
     * @param channel the server listen channel
     * @param soConfig the TCP configuration
     */
    TcpAcceptCompletionHandler(NetListen forListen, TcpAsyncServerChannel channel, TcpSoConfig soConfig) {
        this.forListen = forListen;
        this.channel = channel;
        this.soConfig = soConfig;
    }

    /**
     * Finish channel initialization and start the read flow after a connection is accepted.
     * @param result the accepted client channel
     * @param attachment the runtime context
     */
    @Override
    public void completed(AsynchronousSocketChannel result, SoContext attachment) {
        try {
            this.acceptConnection(result, attachment);
        } finally {
            this.channel.acceptFinished();
        }
    }

    private void acceptConnection(AsynchronousSocketChannel result, SoContext attachment) {
        if (this.forListen.isClose()) {
            this.printLog("ERROR: AcceptFailed, listen is closed.");
            IOUtils.closeQuietly(result);
            return;
        }

        // Re-arm the next accept in advance.
        try {
            this.channel.accept(attachment, this);
        } catch (Throwable e) {
            IOUtils.closeQuietly(result);
            this.failAccept(e);
            return;
        }

        if (this.forListen.isSuspend()) {
            IOUtils.closeQuietly(result);
            this.printLog("ERROR: AcceptFailed, listen is suspend.");
            return;
        }

        if (!this.acceptChannel(result, attachment)) {
            IOUtils.closeQuietly(result);
            return;
        }

        // Create the framework-level channel.
        TcpChannel channel;
        TcpAsyncChannel accepted = null;

        try {
            long channelId = ((SoContextService) attachment).nextID();
            SocketAddress remoteAddr = result.getRemoteAddress();
            TcpSoConfigUtils.configSocket(this.soConfig, result);
            accepted = this.channel.accepted(channelId, result, remoteAddr);
            channel = accepted.newChannel(this.forListen, this.forListen.getInitializer());
        } catch (Throwable e) {
            IOUtils.closeQuietly(accepted == null ? result : accepted);
            logger.error("ERROR: AcceptFailed, " + e.getMessage(), e);
            return;
        }

        // Initialize the channel and start reading.
        try {
            ((SoContextService) attachment).initChannel(channel, true);
            if (!channel.isShutdownInput()) {
                TcpAsyncChannel transport = accepted;
                ((SoContextService) attachment).submitSoTask(new SoDelayTask(0), this).onFinal(f -> {
                    transport.startReading();
                });
            }
        } catch (Throwable e) {
            SoConnectException ee = e instanceof SoConnectException ? (SoConnectException) e : new SoConnectException(e.getMessage(), e);
            try {
                ((SoContextService) attachment).notifyConnectChannelException(channel.getChannelId(), true, ee);
            } finally {
                channel.closeNow();
            }
        }
    }

    /**
     * Log the error and close the listener when accepting a connection fails.
     * @param e the failure cause
     * @param context the runtime context
     */
    @Override
    public void failed(Throwable e, SoContext context) {
        try {
            this.failAccept(e);
        } finally {
            this.channel.acceptFinished();
        }
    }

    private void failAccept(Throwable e) {
        if (e instanceof AsynchronousCloseException && this.forListen.isClose()) {
            return;
        }

        if (this.forListen.getContext().getConfig().isPrintLog()) {
            if (e instanceof SoCloseException) {
                logger.info("ERROR: ListenFailed " + e.getMessage());
            } else {
                logger.error("ERROR: ListenFailed " + e.getMessage(), e);
            }
        }

        this.forListen.closeNow();
    }

    private boolean acceptChannel(AsynchronousSocketChannel result, SoContext attachment) {
        try {
            SocketAddress localAddr = result.getLocalAddress();
            SocketAddress remoteAddr = result.getRemoteAddress();
            if (!((SoContextService) attachment).acceptChannel(remoteAddr)) {
                IOUtils.closeQuietly(result);
                logger.warn("reject(" + this.forListen.getChannelId() + ") R:" + remoteAddr + " -> L:" + localAddr);
                return false;
            } else {
                logger.info("accept(" + this.forListen.getChannelId() + ") R:" + remoteAddr + " -> L:" + localAddr);
                return true;
            }
        } catch (Throwable e) {
            logger.error("ERROR: AcceptFailed, " + e.getMessage(), e);
            return false;
        }
    }

    private void printLog(String msg) {
        if (this.forListen.getContext().getConfig().isPrintLog()) {
            try {
                logger.warn(msg);
            } catch (Exception ignored) {
            }
        }
    }
}
