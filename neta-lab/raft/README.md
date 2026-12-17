# Neta Raft

在 Java 应用内启动 Raft 节点，通过 Neta TCP 复制数据。成员表固定，节点自动选举 Leader。日志、投票和快照保存在各自的数据目录中。

同一构建内使用 JDK 17，加入依赖。

```groovy
implementation project(':raft')
```

以下 Java 示例可分别运行。每次使用新的临时目录，端口仅监听本机。

## 单节点读写

`build()` 会恢复数据并启动节点。等节点当选 Leader 后，写入一个键，再读回它的值。

```java
import java.net.InetSocketAddress;
import java.nio.file.Files;
import net.hasor.raft.RaftConfig;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;

public class KeyValueExample {
    public static void main(String[] args) throws Exception {
        var config = new RaftConfig("settings", "a", Files.createTempDirectory("raft-kv"))
                .localAddress(new InetSocketAddress("127.0.0.1", 9191));

        try (var node = config.build()) {
            node.requestLeader().get(5, SECONDS);
            node.put("color", "blue".getBytes(UTF_8)).get(5, SECONDS);
            var value = node.get("color").get(5, SECONDS);
            System.out.println(new String(value.orElseThrow(), UTF_8));
        }
    }
}
```

输出 `blue`。内置 KV 的 `put`、`delete` 和 `get` 都在 Leader 上执行。`get` 会等当前任期的读取屏障提交并应用后再返回，键不存在时返回 `Optional.empty()`。

## 三节点选举

三个节点共用一份成员表。每个节点使用独立目录，并按自己的 ID 找到监听地址。三票中至少需要两票才能当选。

```text
                 a :9301 (Leader)
                 /              \
          b :9302                c :9303
          (Follower)             (Follower)
```

这里让 a 主动参选，再由它发起一次重选。

```java
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.util.Map;
import net.hasor.raft.RaftConfig;
import static java.util.concurrent.TimeUnit.SECONDS;

public class ElectionExample {
    public static void main(String[] args) throws Exception {
        var voters = Map.of(
                "a", new InetSocketAddress("127.0.0.1", 9301),
                "b", new InetSocketAddress("127.0.0.1", 9302),
                "c", new InetSocketAddress("127.0.0.1", 9303));
        var dir = Files.createTempDirectory("raft-election");

        try (var a = new RaftConfig("demo", "a", dir.resolve("a")).voters(voters).build();
             var b = new RaftConfig("demo", "b", dir.resolve("b")).voters(voters).build();
             var c = new RaftConfig("demo", "c", dir.resolve("c")).voters(voters).build()) {
            var first = a.requestLeader(1).get(5, SECONDS);
            System.out.println(first.term() + " " + first.leaderId().orElseThrow());
            var next = a.requestElection().get(8, SECONDS);
            System.out.println(next.term() + " " + next.leaderId().orElseThrow());
        }
    }
}
```

每行依次为任期和 Leader ID。下面这次运行中，a 在新任期再次当选。

```text
1 a
2 a
```

- `requestLeader(1)` 让本节点竞选，首轮失败后最多再试一次。无参调用只尝试一轮。
- `requestElection()` 让当前 Leader 退位并等待新任期的 Leader。其他成员也可能当选。

跨机器部署时，把回环地址换成成员间可达的 TCP 地址。节点 ID 可用逻辑名，也可写成 `10.0.0.12:9201` 或 `[2001:db8::12]:9201`。实际监听端口由成员表的值决定。重启时保留原集群 ID、节点 ID、成员集合和数据目录。

## 监听一个键

`watch` 在注册时先通过回调通知当前值，之后按本节点应用日志的顺序通知变化。回调在 Raft 线程上执行，耗时工作应交给其他线程。

```java
import java.net.InetSocketAddress;
import java.nio.file.Files;
import net.hasor.raft.RaftConfig;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;

public class WatchExample {
    public static void main(String[] args) throws Exception {
        var config = new RaftConfig("settings", "a", Files.createTempDirectory("raft-watch"))
                .localAddress(new InetSocketAddress("127.0.0.1", 9192));

        try (var node = config.build()) {
            node.requestLeader().get(5, SECONDS);
            try (var watch = node.watch("color", event -> {
                String value = event.value().map(bytes -> new String(bytes, UTF_8)).orElse("-");
                System.out.println(event.kind() + " " + value);
            }).get(5, SECONDS)) {
                node.put("color", "blue".getBytes(UTF_8)).get(5, SECONDS);
                node.delete("color").get(5, SECONDS);
            }
        }
    }
}
```

```text
INITIAL -
PUT blue
DELETE -
```

Follower 也能监听，收到通知的时间可能晚于 Leader 写入完成的时间。安装快照时会收到 `SNAPSHOT`。关闭订阅句柄即可取消监听。

## 自定义命令与快照

配置 `commandHandler` 后，用 `submit` 提交命令。此模式下内置 KV 和按键监听不可用。

下面用一个字节表示计数增量。提交两次后保存快照，关闭节点，再用同一目录和一个新计数器启动。

```text
+2 -> +3 -> snapshot(5) -> close
                               |
          5 <- restore <- restart
```

```java
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import net.hasor.raft.RaftCommandHandler;
import net.hasor.raft.RaftConfig;
import static java.util.concurrent.TimeUnit.SECONDS;

public class CounterExample implements RaftCommandHandler {
    private int count;

    public void apply(long index, byte[] command) {
        count += command[0];
    }

    public byte[] snapshot() {
        return ByteBuffer.allocate(4).putInt(count).array();
    }

    public void restore(byte[] snapshot) {
        count = ByteBuffer.wrap(snapshot).getInt();
    }

    public static void main(String[] args) throws Exception {
        var config = new RaftConfig("counter", "a", Files.createTempDirectory("raft-counter"))
                .localAddress(new InetSocketAddress("127.0.0.1", 9193));

        try (var node = config.commandHandler(new CounterExample()).build()) {
            long term = node.requestLeader().get(5, SECONDS).term();
            node.submit(new byte[]{2}, term).get(5, SECONDS);
            node.submit(new byte[]{3}, term).get(5, SECONDS);
            node.takeSnapshot().get(5, SECONDS);
        }

        var restored = new CounterExample();
        try (var node = config.commandHandler(restored).build()) {
            System.out.println(restored.count);
        }
    }
}
```

输出 `5`。每个节点按相同顺序执行已提交的命令。`snapshot()` 保存完整状态，`restore()` 用快照覆盖当前状态。

`submit(command, term)` 在追加日志前检查 Leader 身份和预期任期。任期已变或本节点已退位时，提交以 `RaftNotLeaderException` 失败。无需指定任期时可调用 `submit(command)`。
