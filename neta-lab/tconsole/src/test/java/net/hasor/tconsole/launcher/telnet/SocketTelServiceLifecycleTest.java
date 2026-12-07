/*
 * Copyright 2015-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.launcher.telnet;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import net.hasor.neta.channel.NetConfig;
import net.hasor.tconsole.TelConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class SocketTelServiceLifecycleTest {
    @Test
    public void failedBindPropagatesAndStopsOwnedWorkers() throws Exception {
        // 观察服务自己创建的工作线程，不检查共享线程或全局进程状态。
        List<Thread> workers = new CopyOnWriteArrayList<>();
        TelConfig config = new TelConfig();
        config.setIdleTimeoutMillis(1000);
        config.setThreadFactory(task -> {
            Thread thread = new Thread(task, "test-tconsole-owned");
            thread.setDaemon(true);
            workers.add(thread);
            return thread;
        });
        try (ServerSocket occupied = new ServerSocket(0); SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            // 失败必须向调用者传播，且不能把工作线程留到外部 close 才回收。
            assertThrows(IOException.class, () -> server.start("127.0.0.1", occupied.getLocalPort()));
            assertNull(server.getListenAddress());
            assertFalse(workers.isEmpty());
            for (Thread worker : workers) {
                worker.join(3000);
                assertFalse(worker.isAlive());
            }
        }
    }

    @Test
    public void closedServiceCanBindAgainWithoutRetainedSessionLimit() throws Exception {
        // 关闭会释放监听状态，允许显式复用这个服务对象。
        try (SocketTelService server = new SocketTelService()) {
            server.start("127.0.0.1", 0);
            assertNotNull(server.getListenAddress());
            server.close();
            assertNull(server.getListenAddress());

            server.start("127.0.0.1", 0);
            assertNotNull(server.getListenAddress());
        }
    }
}
