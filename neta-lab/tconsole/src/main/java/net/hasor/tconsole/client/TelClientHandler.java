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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.logging.Logger;
import net.hasor.cobble.logging.LoggerFactory;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.tconsole.TelAttribute;
import net.hasor.tconsole.launcher.TelUtils;
import static net.hasor.tconsole.TelOptions.ENDCODE_OF_SILENT;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2019年10月30日
 */
class TelClientHandler implements PlayLoadListener, ProtoHandler<String, Object> {
    private static final Logger                 logger = LoggerFactory.getLogger(TelClientHandler.class);
    private final        TelAttribute           telAttribute;
    private final        TelClientEventListener closeListener;
    private final        StringBuilder          receiveDataBuffer;

    private final BasicFuture<Object> passwordPrompt = new BasicFuture<>();
    private final BasicFuture<Object> authentication = new BasicFuture<>();
    private final BasicFuture<Object> activeFuture   = new BasicFuture<>();
    private       boolean             receiveReady;
    private       boolean             inputEnded;

    TelClientHandler(TelAttribute telAttribute, TelClientEventListener closeListener, StringBuilder receiveDataBuffer) {
        this.closeListener = closeListener;
        this.receiveDataBuffer = receiveDataBuffer;
        this.telAttribute = telAttribute;
    }

    void waitPasswordPrompt(long timeout) throws Exception {
        this.passwordPrompt.get(timeout, TimeUnit.MILLISECONDS);
    }

    void waitAuthentication(long timeout) throws Exception {
        this.authentication.get(timeout, TimeUnit.MILLISECONDS);
    }

    private void failInitialization(Throwable failure) {
        this.passwordPrompt.failed(failure);
        this.authentication.failed(failure);
        this.activeFuture.failed(failure);
    }

    void waitActive(long timeout) {
        try {
            this.activeFuture.get(timeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        } catch (TimeoutException e) {
            throw new RuntimeException("TelClient initialize timeout (" + timeout + "ms), server did not respond.", e);
        }
    }

    @Override
    public void onEvent(PlayLoad data) {
        if (!data.isSuccess()) {
            Throwable e = data.getError();
            logger.error(e.getMessage(), e);
            data.getSource().close();
            this.closeListener.onEventClient();
            this.failInitialization(e);
        }
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputEnded = true;
            return false;
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<Object> dst) throws Throwable {
        while (src.hasMore()) {
            this.receiveLine(src.takeMessage());
        }

        if (this.inputEnded) {
            // A console reply can end with EOF instead of a prompt. Publish its last lines
            // before closing output, so sendCommand observes the complete reply on disconnect.
            this.failInitialization(new SoCloseException("Console input ended before initialization finished"));
            context.getChannel().shutdownOutput();
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        }
        return ProtoStatus.Next;
    }

    private void receiveLine(String line) {
        if (!this.receiveReady) {
            if (StringUtils.equals(line, "Password:")) {
                this.passwordPrompt.completed(new Object());
            } else if (StringUtils.equals(line, "Authentication successful.")) {
                this.authentication.completed(new Object());
            } else if (StringUtils.equals(line, "Invalid password.")) {
                this.authentication.failed(new SecurityException("Console authentication failed"));
            }

            String endcode = TelUtils.aString(this.telAttribute, ENDCODE_OF_SILENT);
            // 登录成功后的命令提示符没有换行，可能与第一个静默结束标记处于同一行。
            if (StringUtils.isNotBlank(endcode) && line.endsWith(endcode)) {
                this.receiveReady = true;
                this.activeFuture.completed(new Object());
            }
            return;
        }

        // The pipeline has already decoded UTF-8. Share text with the waiting command thread.
        synchronized (this.receiveDataBuffer) {
            this.receiveDataBuffer.append(line).append('\n');
        }
    }
}
