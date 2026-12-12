/*
 * Copyright 2012 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package net.hasor.tconsole.client;
import java.io.IOException;
import java.net.SocketAddress;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.cobble.logging.LoggerFactory;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;
import net.hasor.tconsole.TelAttribute;
import net.hasor.tconsole.TelOptions;
import net.hasor.tconsole.launcher.AttributeObject;
import net.hasor.tconsole.launcher.TelUtils;
import static net.hasor.tconsole.TelOptions.ENDCODE_OF_SILENT;
import static net.hasor.tconsole.TelOptions.SILENT;

/**
 * 可以连接远端 tConsole 并执行指令。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2019年10月30日
 */
public class TelClient implements TelAttribute, AutoCloseable {
    private static final Logger          logger          = LoggerFactory.getLogger(TelClient.class);
    private static final long            DEFAULT_TIMEOUT = 15_000;
    private final        AttributeObject attributeObject;
    private              String          password;
    private              NetManager      netManager;
    private              NetChannel      channel;
    private final        StringBuilder   receiveDataBuffer;

    public TelClient() {
        this.receiveDataBuffer = new StringBuilder();
        this.attributeObject = new AttributeObject();
        String endcodeOfSilent = "----" + UUID.randomUUID().toString().replace("-", "") + "----";
        this.attributeObject.setAttribute(SILENT, true);                       // 静默输出
        this.attributeObject.setAttribute(ENDCODE_OF_SILENT, endcodeOfSilent); // 结束符
    }

    /** 设置连接时提交的口令；仅在服务端提示 Password 后发送。 */
    public void setPassword(String password) {
        this.password = password;
    }

    /**
     * 远程地址
     */
    public SocketAddress remoteAddress() {
        return this.channel == null ? null : this.channel.getRemoteAddr();
    }

    public boolean isConnected() {
        return this.channel != null && !this.channel.isClose();
    }

    public void connectTo(SocketAddress remote) {
        this.connectTo(remote, DEFAULT_TIMEOUT);
    }

    public void connectTo(SocketAddress remote, long timeout) {
        synchronized (this.receiveDataBuffer) {
            this.receiveDataBuffer.setLength(0);
        }
        this.netManager = new NetManager();

        TelClientHandler handler = new TelClientHandler(this, this::close, receiveDataBuffer);
        this.netManager.subscribe(data -> data.isInbound() && !data.isSuccess(), handler);

        Future<NetChannel> connected = this.netManager.connectAsync(remote, ctx -> {
            ctx.addLastDecoder("max length", new LineBasedFrameHandler(4096, true));
            ctx.addLast("string", new StringDuplex());
            ctx.addLastDecoder("console-response", handler);
        }, TcpProvider.newConfig());

        try {
            this.channel = connected.get(timeout, TimeUnit.MILLISECONDS);
            logger.info("tConsole -> TelClient connect to " + remote);

            // 先完成认证，再发送静默模式等会话命令。
            if (this.password != null) {
                handler.waitPasswordPrompt(timeout);
                this.channel.sendData(this.password + "\n");
                handler.waitAuthentication(timeout);
            }

            // 先进入静默模式；最后一个 set 命令的回复携带标记，客户端据此判断初始化完成。
            StringBuilder sendBuffer = new StringBuilder();
            sendBuffer.append(String.format("set %s=%s\n", TelOptions.SILENT, true));
            for (String key : this.getAttributeNames()) {
                Object attr = this.getAttribute(key);
                if (attr == null) {
                    attr = "";
                }
                if (StringUtils.equalsIgnoreCase(TelOptions.SILENT, key) || StringUtils.equalsIgnoreCase(TelOptions.ENDCODE_OF_SILENT, key)) {
                    continue;
                }

                sendBuffer.append(String.format("set %s=%s\n", key, attr));
            }
            sendBuffer.append(String.format("set %s=%s\n", TelOptions.ENDCODE_OF_SILENT, this.getAttribute(ENDCODE_OF_SILENT)));
            this.channel.sendData(sendBuffer.toString());

            handler.waitActive(timeout);
            logger.info("tConsole -> TelClient initialize ok.");
        } catch (TimeoutException e) {
            logger.error("tConsole -> TelClient connect timeout (" + timeout + "ms) -> " + remote, e);
            this.close();
        } catch (Throwable e) {
            if (e instanceof ExecutionException) {
                e = e.getCause();
            }
            logger.error("tConsole -> TelClient initialize failed -> " + e.getMessage(), e);
            this.close();
        }
    }

    /**
     * 发送命令
     */
    public String sendCommand(String message) {
        return this.sendCommand(message, DEFAULT_TIMEOUT);
    }

    public String sendCommand(String message, long timeout) {
        if (!this.isConnected()) {
            throw new IllegalStateException("the TelClient has been closed or not init.");
        }

        String endcodeOfSilent = TelUtils.aString(this, ENDCODE_OF_SILENT);
        this.channel.sendData(message.trim() + "\n");

        long deadline = System.currentTimeMillis() + timeout;
        while (this.isConnected()) {
            synchronized (this.receiveDataBuffer) {
                int endIndex = this.receiveDataBuffer.indexOf(endcodeOfSilent);
                if (endIndex >= 0) {
                    String response = this.receiveDataBuffer.substring(0, endIndex);
                    this.receiveDataBuffer.setLength(0);
                    return StringUtils.trimBlankEnd(response);
                }
            }
            if (System.currentTimeMillis() > deadline) {
                this.close();
                throw new IllegalStateException("sendCommand timeout (" + timeout + "ms), server did not respond to: " + message.trim());
            }

            try {
                Thread.sleep(10);
            } catch (Exception ignored) {
                // 下一轮重新检查连接状态和等待期限。
            }
        }

        synchronized (this.receiveDataBuffer) {
            return this.receiveDataBuffer.toString();
        }
    }

    @Override
    public void close() {
        if (this.channel != null) {
            try {
                this.channel.close().get();
            } catch (Exception ignored) {
                // 即使通道关闭失败，仍需停止 NetManager。
            }
        }
        if (this.netManager != null) {
            try {
                this.netManager.shutdown();
            } catch (IOException e) {
                logger.error("tConsole -> TelClient close failed -> " + e.getMessage(), e);
            }
        }
    }

    @Override
    public Object getAttribute(String key) {
        return this.attributeObject.getAttribute(key);
    }

    @Override
    public void setAttribute(String key, Object value) {
        if (StringUtils.equalsIgnoreCase(SILENT, key)) {
            throw new UnsupportedOperationException("the client does not support set SILENT attribute.");
        }
        if (StringUtils.equalsIgnoreCase(ENDCODE_OF_SILENT, key)) {
            throw new UnsupportedOperationException("the client does not support set ENDCODE_OF_SILENT attribute.");
        }

        this.attributeObject.setAttribute(key, value);
    }

    @Override
    public Set<String> getAttributeNames() {
        return this.attributeObject.getAttributeNames();
    }
}
