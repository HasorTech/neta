/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.launcher;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.cobble.logging.LoggerFactory;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.tconsole.TelAuthenticator;
import net.hasor.tconsole.TelContext;
import net.hasor.tconsole.TelExecutor;
import net.hasor.tconsole.TelSession;
import static net.hasor.tconsole.TelOptions.*;
import static net.hasor.tconsole.launcher.TelUtils.aBoolean;
import static net.hasor.tconsole.launcher.TelUtils.aInteger;

/**
 * TelSession 接口实现
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2016年09月20日
 */
public abstract class TelSessionObject extends AttributeObject implements TelSession {
    private static final Logger             logger       = LoggerFactory.getLogger(TelSessionObject.class);
    private final        String             sessionID;
    private final        AbstractTelService telContext;
    private final        ByteBuf            dataReader;
    private final        Writer             dataWriter;
    private final        AtomicInteger      commandCount = new AtomicInteger();
    private              TelCommandObject   currentCommand;

    private final TelAuthenticator authenticator;
    private final int              maxAuthenticationFailures;
    private       boolean          authenticated;
    private       int              authenticationFailures;

    public TelSessionObject(AbstractTelService telContext, ByteBuf dataReader, Writer dataWriter) {
        this.sessionID = UUID.randomUUID().toString().replace("-", "");
        this.telContext = telContext;
        this.dataReader = dataReader;
        this.dataWriter = dataWriter;

        this.authenticator = telContext.getAuthenticator();
        this.maxAuthenticationFailures = telContext.getMaxAuthenticationFailures();
        this.authenticated = this.authenticator == null;
    }

    @Override
    public String getSessionID() {
        return this.sessionID;
    }

    @Override
    public int currentCounter() {
        return this.commandCount.get();
    }

    @Override
    public TelContext getTelContext() {
        return this.telContext;
    }

    @Override
    public void writeMessage(String message) {
        if (message == null) {
            return;
        }
        if (!this.isClose()) {
            try {
                this.dataWriter.write(message);
                this.dataWriter.flush();
            } catch (IOException e) {
                logger.error(e.getMessage(), e);
            }
        }
    }

    public final boolean isAuthenticated() {
        return this.authenticated;
    }

    /** 认证输入不进入命令解析，不计入指令计数，也不写入执行日志。 */
    private void authenticate(String password) {
        boolean accepted;
        try {
            accepted = this.authenticator.authenticate(this, password);
        } catch (Exception failure) {
            // 校验异常按失败处理，不把可能包含口令的异常内容输出到终端或日志。
            logger.warn("tConsole -> authentication verifier failed");
            accepted = false;
        }

        if (accepted) {
            this.authenticated = true;
            this.writeMessageLine("Authentication successful.");
            this.printCmd();
            return;
        }

        this.writeMessageLine("Invalid password.");
        if (this.maxAuthenticationFailures != -1 && ++this.authenticationFailures >= this.maxAuthenticationFailures) {
            this.writeMessageLine("Too many authentication failures.");
            this.dataReader.clear();
            this.close();
        } else {
            this.writeMessageLine("Password:");
        }
    }

    private void printCmd() {
        boolean silent = aBoolean(this, SILENT);    // 静默
        if (!silent) {
            writeMessage(this.telContext.getPrompt());
        }
    }

    public boolean tryReceiveEvent() throws IOException {
        if (this.isClose() || aBoolean(this, CLOSE_SESSION)) {
            return false;
        }

        if (this.currentCommand == null) {
            if (!this.dataReader.hasLine()) {
                return false;
            }

            try {
                String readData = this.dataReader.readLine(StandardCharsets.UTF_8);
                this.dataReader.flush();
                if (!this.authenticated) {
                    this.authenticate(readData);
                    return true;
                }

                readData = readData.trim();
                if (StringUtils.isBlank(readData)) {
                    this.printCmd();
                    return true;
                }

                this.currentCommand = this.createTelCommand(readData);
            } catch (Exception e) {
                this.dataReader.clear();
                writeMessageLine(e.getMessage());
                this.printCmd();
                return true;
            }
        }

        // 命令行已消费；分段到达的正文留在缓冲区，交给同一条命令继续读取。
        int cmdBodyLen = this.currentCommand.commandBodyLength(this.dataReader, StandardCharsets.UTF_8);
        if (cmdBodyLen == -1) {
            return true;
        }

        String readData = this.dataReader.readString(cmdBodyLen, StandardCharsets.UTF_8);
        this.dataReader.flush();
        this.currentCommand.prepareBody(readData);
        this.execCommand(this.currentCommand);
        this.currentCommand = null;
        return true;
    }

    private void execCommand(TelCommandObject command) {
        logger.info("tConsole -> exec " + command.getCommandName() + " ,counter =" + this.currentCounter());
        long doStartTime = System.currentTimeMillis();
        String result;
        try {
            result = command.doCommand();
        } catch (Throwable e) {
            StringWriter sw = new StringWriter();
            e.printStackTrace(new PrintWriter(sw));
            result = sw.toString();
        }

        boolean silent = aBoolean(this, SILENT);    // 静默
        boolean cost = aBoolean(this, COST);        // 成本
        if (!silent && cost) {
            result = result + "\r\n--------------\r\n";
            result = result + ("cost time: " + (System.currentTimeMillis() - doStartTime) + "ms.");
        }

        if (StringUtils.isNotBlank(result)) {
            writeMessageLine(result);
        }

        boolean doClose = aBoolean(this, CLOSE_SESSION);
        if (doClose) {
            if (!silent) {
                writeMessageLine("bye.");
            }
            IOUtils.closeQuietly(this.dataWriter);
        } else {
            this.printCmd();
        }

        command.complete();
        this.commandCount.incrementAndGet();

        int executorNum = aInteger(this, MAX_EXECUTOR_NUM);
        if (executorNum > 0 && this.commandCount.get() >= executorNum) {
            this.close();
        }
    }

    private TelCommandObject createTelCommand(String inputString) {
        String requestCMD = inputString;
        String requestArgs = "";
        int cmdIndex = inputString.indexOf(" ");
        if (cmdIndex > 0) {
            requestCMD = inputString.substring(0, cmdIndex);
            requestArgs = inputString.substring(cmdIndex + 1);
        }

        TelExecutor executor = this.telContext.findCommand(requestCMD);
        if (executor == null) {
            throw new UnsupportedOperationException("'" + requestCMD + "' is bad command.");
        }

        if (StringUtils.isBlank(requestArgs)) {
            return new TelCommandObject(this, executor, requestCMD, new String[0]);
        } else {
            return new TelCommandObject(this, executor, requestCMD, requestArgs.split(" "));
        }
    }

    @Override
    public void close(int afterSeconds, boolean countdown) {
        this.setAttribute(CLOSE_SESSION, "true");

        if (afterSeconds > 0) {
            try {
                for (int i = afterSeconds; i > 0; i--) {
                    if (countdown) {
                        this.writeMessageLine("exit after " + i + " seconds.");
                    }
                    Thread.sleep(1000);
                }
            } catch (Exception ignored) {
                // 倒计时中断时，会话的关闭标记已经生效。
            }
        }
    }
}
