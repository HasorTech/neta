# Neta Raft 框架

&emsp;&emsp;基于 Neta TCP 的嵌入式 Raft 实现，供 Java 应用在节点间复制键值数据和业务命令。

----------
## 特性

01. 支持单节点运行和固定成员的多节点集群，自动选举 Leader。
02. 提供内置 KV，支持写入、读取、删除和按 key 监听。
03. 支持自定义命令和快照，通过 Cobble 的 `Future` 返回异步操作结果。
04. 使用 WAL 保存日志和投票信息，支持后台快照、日志压缩和重启恢复。

## 样例

在同一个 Gradle 构建中加入依赖，使用 JDK 17 运行示例。

```groovy
implementation project(':neta-raft')
```

启动单节点，等待选出 Leader，然后写入并读取一个键。

```java
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.raft.RaftConfig;
import net.hasor.raft.RaftNode;
import net.hasor.raft.model.RaftRole;

public final class RaftExample {
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9191;
        Path directory = Path.of(args.length > 1 ? args[1] : "build/raft-kv-example");
        CountDownLatch elected = new CountDownLatch(1);
        RaftConfig config = new RaftConfig("config-cluster", "node-a", directory)
                .localAddress(new InetSocketAddress("127.0.0.1", port))
                .onLeadership(leadership -> {
                    if (leadership.role() == RaftRole.LEADER) {
                        elected.countDown();
                    }
                });

        try (RaftNode node = config.build()) {
            if (!elected.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Raft 选举超时");
            }

            String key = "config/timeout";
            node.put(key, "5000".getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
            byte[] value = node.get(key).get(5, TimeUnit.SECONDS).orElseThrow();
            System.out.println(new String(value, StandardCharsets.UTF_8));
        }
    }
}
```

运行 `RaftExample.main()`，应用输出如下。

```text
5000
```

## 三节点示例

下面的程序在一个 JVM 内启动三个 Raft 节点。三个节点使用同一份成员表，各自监听一个 TCP 端口并使用独立的数据目录。程序先订阅一个键，然后在三个节点保持在线的情况下请求重选，再让一个 Follower 主动参选。

```java
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.raft.RaftConfig;
import net.hasor.raft.RaftNode;
import net.hasor.raft.model.RaftRole;
import net.hasor.raft.model.RaftWatchEvent;
import net.hasor.raft.model.RaftWatchKind;

public final class RaftClusterExample {
    public static void main(String[] args) throws Exception {
        int firstPort = args.length > 0 ? Integer.parseInt(args[0]) : 9301;
        Path directory = Path.of(args.length > 1 ? args[1] : "build/raft-cluster-example");
        Map<String, InetSocketAddress> voters = Map.of(
                "node-a", new InetSocketAddress("127.0.0.1", firstPort),
                "node-b", new InetSocketAddress("127.0.0.1", firstPort + 1),
                "node-c", new InetSocketAddress("127.0.0.1", firstPort + 2));

        try (RaftNode a = start("node-a", directory, voters);
             RaftNode b = start("node-b", directory, voters);
             RaftNode c = start("node-c", directory, voters)) {
            List<RaftNode> nodes = List.of(a, b, c);
            Map<String, RaftNode> byId = Map.of("node-a", a, "node-b", b, "node-c", c);
            RaftNode leader = awaitLeader(nodes);
            System.out.println("Leader = " + leader.leadership().leaderId().orElseThrow()
                    + ", term = " + leader.leadership().term());

            RaftNode follower = nodes.stream().filter(node -> node != leader).findFirst().orElseThrow();
            String key = "config/timeout";
            var events = new LinkedBlockingQueue<RaftWatchEvent>();

            try (var watch = follower.watch(key, events::add).get(5, TimeUnit.SECONDS)) {
                printNextEvent(events);
                leader.put(key, "5000".getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
                printNextEvent(events);

                // 当前 Leader 请求重选，任意投票节点都可以当选。
                var elected = leader.requestElection().get(8, TimeUnit.SECONDS);
                String newLeaderId = elected.leaderId().orElseThrow();
                RaftNode newLeader = byId.get(newLeaderId);
                System.out.println("New Leader = " + newLeaderId + ", term = " + elected.term());

                byte[] value = newLeader.get(key).get(5, TimeUnit.SECONDS).orElseThrow();
                System.out.println("get = " + new String(value, StandardCharsets.UTF_8));

                // 让已应用最新写入的 Follower 主动参选。
                RaftNode candidate = nodes.stream().filter(node -> node != newLeader).findFirst().orElseThrow();
                awaitLatestWrite(newLeader, candidate);
                var winner = candidate.requestLeader(1).get(5, TimeUnit.SECONDS);
                System.out.println("Requested Leader = " + winner.leaderId().orElseThrow()
                        + ", term = " + winner.term());

                candidate.delete(key).get(5, TimeUnit.SECONDS);
                printNextEvent(events);
            }
        }
    }

    private static RaftNode start(String nodeId, Path directory, Map<String, InetSocketAddress> voters) throws Exception {
        return new RaftConfig("cluster-example", nodeId, directory.resolve(nodeId))
                .voters(voters)
                .build();
    }

    private static RaftNode awaitLeader(List<RaftNode> nodes) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() - deadline < 0) {
            for (RaftNode node : nodes) {
                if (node.leadership().role() == RaftRole.LEADER) {
                    return node;
                }
            }
            Thread.sleep(20);
        }
        throw new IllegalStateException("Raft 选举超时");
    }

    private static void awaitLatestWrite(RaftNode leader, RaftNode candidate) throws Exception {
        String key = "campaign-ready";
        var applied = new LinkedBlockingQueue<Long>();
        try (var watch = candidate.watch(key, event -> {
            if (event.kind() == RaftWatchKind.PUT) {
                applied.add(event.revision());
            }
        }).get(5, TimeUnit.SECONDS)) {
            byte[] marker = Long.toString(leader.leadership().term()).getBytes(StandardCharsets.UTF_8);
            long revision = leader.put(key, marker).get(5, TimeUnit.SECONDS);
            Long observed = applied.poll(5, TimeUnit.SECONDS);
            if (observed == null || observed != revision) {
                throw new IllegalStateException("候选节点追赶日志超时");
            }
        }
    }

    private static void printNextEvent(LinkedBlockingQueue<RaftWatchEvent> events) throws InterruptedException {
        RaftWatchEvent event = events.poll(5, TimeUnit.SECONDS);
        if (event == null) {
            throw new IllegalStateException("监听事件超时");
        }

        String value = event.value()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                .orElse("<absent>");
        System.out.println(event.kind() + " " + event.key() + " = " + value);
    }
}
```

使用新数据目录运行 `RaftClusterExample.main()`，输出类似如下。实际 Leader 由选举决定。

```text
Leader = node-a, term = 1
INITIAL config/timeout = <absent>
PUT config/timeout = 5000
New Leader = node-c, term = 2
get = 5000
Requested Leader = node-a, term = 3
DELETE config/timeout = <absent>
```

分进程运行时，每个进程只调用一次 `start(...)`，并在成员表中填入其他节点可访问的地址。

## 节点 ID 和 TCP 地址

网关可用通告 IP 和固定节点端口作为 `RaftConfig` 的 `nodeId` 及成员表的键。IPv4 写成 `10.0.0.12:9201`，IPv6 写成 `[2001:db8::12]:9201`。成员表的值是实际 Raft TCP 地址，可以为该节点配置另一个端口，例如 `9301`。配置会规范化地址 ID，IPv6 使用小写压缩写法，`RaftConfig.nodeId()` 返回可与 `leadership().leaderId()` 比较的规范形式。

现有逻辑 ID（例如 `node-a`）继续按原字符串和大小写使用。当前 WAL 和线协议沿用原先的字符串格式。用原节点 ID 和投票成员集合可以重开已有逻辑 ID 的目录。采用地址 ID 的集群需要各成员都使用支持该格式的版本。旧整数 ID 等过期格式仍会报版本不兼容，已有投票身份从逻辑 ID 改为地址 ID 时也会报 WAL 身份不匹配。

## 在指定任期提交自定义命令

通过 `commandHandler(...)` 配置自定义命令后，调用 `node.submit(command, expectedTerm)`。把任务开始时观察到的 Leader 任期传给提交方法。Raft 串行线程在追加日志前检查本机角色和任期，匹配时才追加，返回的 Cobble `Future<Long>` 在本机应用完成后给出日志索引。角色或任期不匹配时，future 以 `RaftNotLeaderException` 失败，可通过 `leadership()` 和 `expectedTerm()` 查看拒绝时的状态与请求任期。

## 重新选举

`requestElection()` 由当前 Leader 调用。它退回 Follower 并停止发送 Leader 心跳，各节点按正常超时机制重选。返回的 Cobble `Future<RaftLeadership>` 在观察到新任期的 Leader 后完成，原 Leader 也可以再次当选。等待上限为配置的最大选举超时的四倍。在 Follower 上调用会收到 `RaftNotLeaderException`。

`requestLeader(maxRetries)` 由希望当选的节点调用。无参 `requestLeader()` 等价于 `requestLeader(0)`，只尝试一轮。传入 `1` 时，首轮失败后按选举定时最多再试一次。本节点拿到多数票并当选后，Future 返回其 `RaftLeadership`。用完次数或节点关闭时，Future 以异常完成。每轮都沿用正式投票规则，更高任期的投票请求可能使原 Leader 退位。

## 监听数据

示例用 `watch(key, events::add)` 监听仍在线的节点。注册先收到 `INITIAL`，键发生变化后收到 `PUT` 或 `DELETE`。节点安装快照时也会通知 `SNAPSHOT`。监听的是该节点已应用的数据，Follower 上的通知可能晚于 Leader 的写入结果。关闭订阅句柄即可取消监听。

## 验证和打包

```sh
./gradlew :neta-raft:test :neta-raft:assemble
```
