/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.launcher.telnet;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.cobble.logging.LoggerFactory;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.tconsole.TelOptions;
import net.hasor.tconsole.launcher.TelSessionObject;
import net.hasor.tconsole.launcher.TelUtils;

/**
 * Handles a server-side channel.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2016年09月20日
 */
class SocketTelHandler implements ProtoHandler<ByteBuf, ByteBuf> {
    private static final int CTRL_C = 0x03;
    private static final int IAC    = 0xff;
    private static final int IP     = 0xf4;
    private static final int SB     = 0xfa;
    private static final int SE     = 0xf0;

    private enum InputState {
        DATA,
        COMMAND,
        OPTION,
        SUBNEGOTIATION,
        SUBCOMMAND
    }

    private static final Logger            logger     = LoggerFactory.getLogger(SocketTelHandler.class);
    private final        Predicate<String> inBoundMatcher;
    private final        SocketTelService  telContext;
    private final        ExecutorService   executor;
    private final        ByteBuf           dataReader;
    private              InputState        inputState = InputState.DATA;

    SocketTelHandler(SocketTelService telContext, ExecutorService executor, Predicate<String> inBoundMatcher) {
        this.executor = executor;
        this.inBoundMatcher = inBoundMatcher == null ? s -> true : inBoundMatcher;
        this.telContext = telContext;
        this.dataReader = ByteBufAllocator.DEFAULT.buffer();
    }

    @Override
    public void onActive(ProtoContext ctx) throws Throwable {
        NetChannel channel = (NetChannel) ctx.getChannel();
        InetSocketAddress remoteAddr = (InetSocketAddress) channel.getRemoteAddr();
        InetSocketAddress localAddr = (InetSocketAddress) channel.getLocalAddr();
        String remoteAddrStr = remoteAddr.getAddress().getHostAddress();

        if (!this.inBoundMatcher.test(remoteAddrStr) || !this.telContext.acceptSession(channel)) {
            this.printReject(ctx, remoteAddr);
            channel.close();
            return;
        }

        logger.info("tConsole -> accept inBound socket ,remoteAddress = " + remoteAddrStr);

        SocketWriter dataWriter = new SocketWriter(channel);
        TelSessionObject sessionObj = new TelSessionObject(this.telContext, this.dataReader, dataWriter) {
            public boolean isClose() {
                return dataWriter.isClose();
            }
        };
        sessionObj.setAttribute(TelOptions.SILENT, this.telContext.isSilent());
        sessionObj.setAttribute(TelOptions.ENDCODE_OF_SILENT, this.telContext.encodedOfSilent());
        ctx.context(TelSessionObject.class, sessionObj);
        ctx.context(SocketWriter.class, dataWriter);

        if (!sessionObj.isAuthenticated()) {
            // 认证提示立即输出；认证前不显示欢迎信息和命令提示符。
            sessionObj.writeMessageLine("Password:");
            ctx.sendData(dataWriter.drainMessage().getBytes(StandardCharsets.UTF_8));
        } else {
            // .异步延迟 200ms 打印欢迎信息，留给例如 silent 生效空间。
            this.executor.submit(() -> {
                try {
                    Thread.sleep(200);
                    printWelcome(ctx, remoteAddr, localAddr);
                } catch (Exception ignored) {
                    // 欢迎信息是延迟发送的，此时会话可能已经关闭。
                }
            });
        }

        logger.info("tConsole -> trigger TelSessionListener.sessionCreated");
    }

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws IOException {
        this.telContext.touchSession((NetChannel) ctx.getChannel());
        TelSessionObject telSession = ctx.context(TelSessionObject.class);
        SocketWriter dataWriter = ctx.context(SocketWriter.class);

        while (src.hasMore()) {
            ByteBuf buf = src.takeMessage();
            try {
                if ((long) this.dataReader.readableBytes() + buf.readableBytes() > this.telContext.maxPendingBytes()) {
                    ctx.getChannel().close();
                    return ProtoStatus.Next;
                }

                if (this.readUntilInterrupt(buf)) {
                    logger.info("tConsole -> ^C exit");
                    ctx.getChannel().close();
                    return ProtoStatus.Next;
                }
                this.dataReader.flush();
            } finally {
                buf.free();
            }
        }

        // A Telnet control sequence alone does not request a command prompt.
        if (this.dataReader.readableBytes() == 0) {
            return ProtoStatus.Next;
        }

        // A command with an incomplete body can yield without consuming any bytes.
        int lastBufferSize = this.dataReader.readableBytes();
        while (telSession.tryReceiveEvent()) {
            if (lastBufferSize == this.dataReader.readableBytes()) {
                break;
            }
            lastBufferSize = this.dataReader.readableBytes();
        }

        String responseMessage = dataWriter.drainMessage();
        boolean closeSession = dataWriter.isCloseRequested() || TelUtils.aBoolean(telSession, TelOptions.CLOSE_SESSION);

        if (!closeSession && telSession.isAuthenticated() && this.dataReader.readableBytes() == 0) {
            boolean noSilent = !TelUtils.aBoolean(telSession, TelOptions.SILENT);
            if (noSilent) {
                if (StringUtils.isBlank(responseMessage)) {
                    responseMessage = this.telContext.getPrompt();
                }
            } else {
                String codeOfSilent = TelUtils.aString(telSession, TelOptions.ENDCODE_OF_SILENT);
                if (StringUtils.isNotBlank(codeOfSilent)) {
                    responseMessage = responseMessage + codeOfSilent + "\n";
                }
            }
        }

        if (StringUtils.isNotBlank(responseMessage)) {
            ctx.sendData(responseMessage.getBytes());
        }
        if (closeSession) {
            ctx.getChannel().close();
        }

        return ProtoStatus.Next;
    }

    // TCP may split a Telnet command at any byte. Only application data reaches the line reader.
    private boolean readUntilInterrupt(ByteBuf input) {
        while (input.readableBytes() > 0) {
            int value = input.readUInt8();
            switch (this.inputState) {
                case DATA -> {
                    if (value == CTRL_C) {
                        return true;
                    }
                    if (value == IAC) {
                        this.inputState = InputState.COMMAND;
                    } else {
                        this.dataReader.writeByte((byte) value);
                    }
                }
                case COMMAND -> {
                    // IAC IP is complete here. Some clients append a separate DO TIMING-MARK.
                    if (value == IP) {
                        return true;
                    }
                    if (value == SB) {
                        this.inputState = InputState.SUBNEGOTIATION;
                    } else if (value >= 0xfb && value <= 0xfe) {
                        // WILL, WONT, DO and DONT each consume one option byte, possibly 0x03.
                        this.inputState = InputState.OPTION;
                    } else {
                        if (value == IAC) {
                            this.dataReader.writeByte((byte) IAC);
                        }
                        this.inputState = InputState.DATA;
                    }
                }
                case OPTION -> this.inputState = InputState.DATA;
                case SUBNEGOTIATION -> {
                    if (value == IAC) {
                        this.inputState = InputState.SUBCOMMAND;
                    }
                }
                case SUBCOMMAND -> this.inputState = value == SE ? InputState.DATA : InputState.SUBNEGOTIATION;
            }
        }
        return false;
    }

    private void printReject(ProtoContext ctx, InetSocketAddress remoteAddr) throws IOException {
        String remoteAddress = remoteAddr.getAddress().getHostAddress();
        logger.warn("tConsole -> reject inBound socket ,remoteAddress = " + remoteAddress);
        this.outString(ctx, "--------------------------------------------\r\n\r\n");
        this.outString(ctx, "I'm sorry you are not allowed to connect tConsole.\r\n\r\n");
        this.outString(ctx, " your address is :" + remoteAddress + "\r\n");
        this.outString(ctx, "--------------------------------------------\r\n");
    }

    private void printWelcome(ProtoContext ctx, InetSocketAddress remoteAddr, InetSocketAddress localAddr) throws IOException {
        TelSessionObject telSession = ctx.context(TelSessionObject.class);
        if (TelUtils.aBoolean(telSession, TelOptions.SILENT)) {
            logger.info("tConsole -> silent, ignore Welcome info.");
            return;
        }

        logger.info("tConsole -> send Welcome info.");
        // Send greeting for a new connection.
        this.outString(ctx, "--------------------------------------------\r\n\r\n");
        this.outString(ctx, "Welcome to tConsole!\r\n");
        this.outString(ctx, "\r\n");
        this.outString(ctx, "     login : " + new Date() + " now. form " + remoteAddr + "\r\n");
        this.outString(ctx, "    workAt : " + localAddr + "\r\n");
        this.outString(ctx, "Tips: You can enter a 'help' or 'help -a' for more information.\r\n");
        this.outString(ctx, "use the 'exit' or 'quit' out of the console.\r\n");
        this.outString(ctx, "--------------------------------------------\r\n");
        this.outString(ctx, this.telContext.getPrompt());
    }

    private Future<?> outString(ProtoContext ctx, String message) throws IOException {
        return ctx.sendData(message.getBytes());
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
        logger.error("tConsole error->" + e.getMessage(), e);
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.telContext.removeSession((NetChannel) context.getChannel());
        this.dataReader.free();
        logger.info("tConsole -> trigger TelSessionDestroyListener.sessionDestroyed");
    }
}
