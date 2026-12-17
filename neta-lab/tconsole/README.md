# Neta tConsole

为 Java 应用添加交互命令。同一个命令既可以在进程的标准输入输出上执行，也可以通过 Telnet 连接执行。

```text
TelClient ---- TCP ----> SocketTelService ---+
                                            +--> HelloCommand
System.in -------------> HostTelService ----+
```

同一构建内使用 JDK 17，加入依赖。

```groovy
implementation project(':tconsole')
```

## 定义命令

把下面的类保存为 `HelloCommand.java`。后面的示例都放在同一个包里。

```java
import net.hasor.tconsole.TelCommand;
import net.hasor.tconsole.TelExecutor;

public class HelloCommand implements TelExecutor {
    public String helpInfo() {
        return "hello <name>";
    }

    public String doCommand(TelCommand command) {
        String[] args = command.getCommandArgs();
        return args.length == 0 ? helpInfo() : "Hello, " + args[0] + "!";
    }
}
```

`addCommand("hello", new HelloCommand())` 注册命令。`help hello` 查看用法，`hello Neta` 执行命令。

## Server 模式

运行 `ConsoleServer`，保持服务端窗口打开。在该窗口按回车停止服务。

```java
import net.hasor.tconsole.launcher.telnet.SocketTelService;

public class ConsoleServer {
    public static void main(String[] args) throws Exception {
        try (var server = new SocketTelService()) {
            server.addCommand("hello", new HelloCommand());
            server.start("127.0.0.1", 2180);
            System.out.println("Listening on 127.0.0.1:2180");
            System.in.read();
        }
    }
}
```

示例只监听本机。`start(2180)` 会监听所有 IPv4 地址。默认未开启认证。

## Client 模式

保持 `ConsoleServer` 运行，在另一个进程启动 `ConsoleClient`。

```java
import java.net.InetSocketAddress;
import net.hasor.tconsole.client.TelClient;

public class ConsoleClient {
    public static void main(String[] args) {
        try (var client = new TelClient()) {
            client.connectTo(new InetSocketAddress("127.0.0.1", 2180));
            System.out.println(client.sendCommand("hello Neta"));
        }
    }
}
```

客户端输出 `Hello, Neta!`。也可以用 Telnet 客户端连接 `127.0.0.1` 的 `2180` 端口，输入 `exit` 结束当前会话。

## Host 模式

只需要本地交互时，运行 `LocalConsole` 即可，不占用网络端口。

```java
import java.io.InputStreamReader;
import java.io.PrintWriter;
import net.hasor.tconsole.launcher.hosts.HostTelService;

public class LocalConsole {
    public static void main(String[] args) throws Exception {
        try (var console = new HostTelService()) {
            console.addCommand("hello", new HelloCommand());
            var input = new InputStreamReader(System.in);
            var output = new PrintWriter(System.out, true);
            console.startAt(false, input, output).get();
        }
    }
}
```

`false` 表示在当前线程读取输入。输入 `exit` 或 `quit` 退出。

```text
tConsole>hello Neta
Hello, Neta!
tConsole>exit
bye.
```

## 连接认证

下面的示例在同一进程内启动服务端和客户端，使用本机临时端口。运行前设置非空环境变量 `CONSOLE_PASSWORD`。

```java
import java.security.MessageDigest;
import net.hasor.neta.channel.NetConfig;
import net.hasor.tconsole.TelConfig;
import net.hasor.tconsole.client.TelClient;
import net.hasor.tconsole.launcher.telnet.SocketTelService;
import static java.nio.charset.StandardCharsets.UTF_8;

public class PasswordExample {
    public static void main(String[] args) throws Exception {
        String password = System.getenv("CONSOLE_PASSWORD");
        if (password == null || password.isBlank()) {
            throw new IllegalArgumentException("CONSOLE_PASSWORD");
        }

        byte[] expected = password.getBytes(UTF_8);
        var config = new TelConfig();
        config.setAuthenticator((session, input) ->
                MessageDigest.isEqual(expected, input.getBytes(UTF_8)));

        try (var server = new SocketTelService(new NetConfig(), config);
             var client = new TelClient()) {
            server.addCommand("hello", new HelloCommand());
            server.start("127.0.0.1", 0);

            client.setPassword(password);
            client.connectTo(server.getListenAddress());
            System.out.println(client.sendCommand("hello Neta"));
        }
    }
}
```

认证通过后输出 `Hello, Neta!`。认证前的输入只用于校验口令。默认连续失败 3 次关闭连接，可用 `setMaxAuthenticationFailures` 调整，`-1` 表示不限次数。
