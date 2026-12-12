/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.tconsole.launcher.telnet;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.tconsole.TelAuthenticator;
import net.hasor.tconsole.TelConfig;
import net.hasor.tconsole.launcher.AbstractTelService;

/**
 * tConsole 服务，提供 Telnet 形式的交互界面。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2016年09月20日
 */
public class SocketTelService extends AbstractTelService implements AutoCloseable {
    private final NetConfig                       netConfig;
    private final TelConfig                       telConfig;
    private       NetManager                      netManager;
    private       NetListen                       netListen;
    private       ExecutorService                 workers;
    private final ConcurrentMap<NetChannel, Long> sessions     = new ConcurrentHashMap<>();
    private final AtomicInteger                   sessionCount = new AtomicInteger();

    @Override
    protected TelAuthenticator getAuthenticator() {
        return this.telConfig.getAuthenticator();
    }

    @Override
    protected int getMaxAuthenticationFailures() {
        return this.telConfig.getMaxAuthenticationFailures();
    }

    boolean acceptSession(NetChannel channel) {
        if (this.sessionCount.incrementAndGet() > this.telConfig.getMaxSessions()) {
            this.sessionCount.decrementAndGet();
            return false;
        }

        this.sessions.put(channel, System.nanoTime());
        return true;
    }

    void touchSession(NetChannel channel) {
        this.sessions.computeIfPresent(channel, (key, value) -> System.nanoTime());
    }

    void removeSession(NetChannel channel) {
        if (this.sessions.remove(channel) != null) {
            this.sessionCount.decrementAndGet();
        }
    }

    int maxPendingBytes() {
        return this.telConfig.getMaxPendingBytes();
    }

    public SocketAddress getListenAddress() {
        return this.netListen == null ? null : this.netListen.getLocalAddr();
    }

    private void expireSessions() {
        long now = System.nanoTime();
        long timeout = TimeUnit.MILLISECONDS.toNanos(this.telConfig.getIdleTimeoutMillis());
        this.sessions.forEach((channel, last) -> {
            if (now - last >= timeout) {
                channel.close();
            }
        });
    }

    public SocketTelService() {
        this(new NetConfig(), new TelConfig());
    }

    public SocketTelService(NetConfig netConfig, TelConfig telConfig) {
        this.netConfig = netConfig;
        this.telConfig = telConfig;
    }

    public void start(int listenPort) throws IOException {
        this.start(new InetSocketAddress("0.0.0.0", listenPort), s -> true);
    }

    public void start(String listenAddr, int listenPort) throws IOException {
        this.start(new InetSocketAddress(listenAddr, listenPort), s -> true);
    }

    public synchronized void start(InetSocketAddress listen, Predicate<String> inBoundMatcher) throws IOException {
        if (this.netManager != null) {
            throw new IllegalStateException("tConsole -> has start");
        }

        try {
            this.silent(telConfig.isSilent());

            String shortName = "tConsole-Work";
            int workSize = Math.max(2, telConfig.getWorkSize());
            ThreadFactory factory = telConfig.getThreadFactory();
            if (factory == null) {
                factory = ThreadUtils.threadFactory(SocketTelService.class.getClassLoader(), shortName, true);
            }
            ScheduledThreadPoolExecutor workerExecutor = new ScheduledThreadPoolExecutor(workSize, factory);

            // Record the executor before scheduling or binding so startup failures can release it.
            this.workers = workerExecutor;
            if (this.telConfig.getIdleTimeoutMillis() > 0) {
                workerExecutor.scheduleWithFixedDelay(this::expireSessions, 100, 100, TimeUnit.MILLISECONDS);
            }
            workerExecutor.setMaximumPoolSize(workSize);
            logger.info("tConsole -> create TelnetHandler , threadShortName=" + shortName + " , workThreadSize = " + workSize);

            this.netManager = new NetManager(netConfig);
            logger.info("tConsole -> starting... at " + listen);
            this.netListen = this.netManager.bind(listen, ctx -> {
                ctx.addLastDecoder(new SocketTelHandler(this, workerExecutor, inBoundMatcher));
            }, TcpProvider.newConfig());
            logger.info("tConsole -> bindSocket at " + listen);
        } catch (Throwable e) {
            logger.error("tConsole -> start failed, " + e.getMessage(), e);
            this.close();
            if (e instanceof IOException failure) {
                throw failure;
            }
            if (e instanceof RuntimeException failure) {
                throw failure;
            }
            if (e instanceof Error failure) {
                throw failure;
            }

            throw new IOException("Cannot start tConsole", e);
        }
    }

    @Override
    public synchronized void close() {
        if (this.workers != null) {
            this.workers.shutdownNow();
            this.workers = null;
        }

        this.sessions.keySet().forEach(NetChannel::close);
        if (this.netListen != null) {
            logger.info("tConsole -> netListen.close");
            this.netListen.suspend();
            this.netListen.close();
            this.netListen = null;
        }

        if (this.netManager != null) {
            try {
                this.netManager.shutdown();
                this.netManager = null;
            } catch (IOException e) {
                logger.error(e.getMessage(), e);
            }
        }
    }
}