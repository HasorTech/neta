# Telnet Console 框架

&emsp;&emsp;提供一个 Telnet 环境支持，给予没有界面类的应用一个可以通过命令行进行交互的工具。

----------

## 特性

01. 支持监听本地端口提供 Telnet 交互的界面。
02. 支持基于标准输入输出构建交互控制台的能力。
03. 利用 tConsole 可以轻松构建命令工具包。

## 样例

实现一个控制台命令。

```java
public class HelloWordExecutor implements TelExecutor {
    /** 命令的帮助信息，在 help <command> 时候输出这个信息 */
    public String helpInfo() {
        return "hello help.";
    }

    /** 执行命令体 */
    public String doCommand(TelCommand telCommand) throws Throwable {
        return "you say ->" + telCommand.getCommandName();
    }
}
```

## Server 模式

利用 tConsole 构建 telnet 服务端，并通过系统命令行来交互。

```java
static void main(String[] args) {
    SocketTelService server = new SocketTelService();
    server.addCommand("hello", new HelloWordExecutor());
    server.start(2180);
  
```

输入 `telnet 127.0.0.1 2180` 之后

```text
>telnet 127.0.0.1 2180
Trying 127.0.0.1...
Connected to 127.0.0.1.
Escape character is '^]'.
--------------------------------------------

Welcome to tConsole!

     login : Tue Jan 07 14:26:29 CST 2020 now. form /127.0.0.1:60023
    workAt : /127.0.0.1:2180
Tips: You can enter a 'help' or 'help -a' for more information.
use the 'exit' or 'quit' out of the console.
--------------------------------------------
tConsole>
```

## 连接认证

配置 `TelAuthenticator` 后，连接先进入口令验证，通过后才解析命令。验证器可以读取会话信息并接入自己的认证系统；未配置时直接进入命令模式。

```java
byte[] expected = System.getenv("CONSOLE_PASSWORD").getBytes(StandardCharsets.UTF_8);
TelConfig config = new TelConfig();
config.

setAuthenticator((session, password) ->
        MessageDigest.

isEqual(expected, password.getBytes(StandardCharsets.UTF_8)));
        config.

setMaxAuthenticationFailures(3); // 默认 3 次；-1 表示不限次数

SocketTelService server = new SocketTelService(new NetConfig(), config);
server.

start("127.0.0.1",2180);
```

```text
Password:
错误口令
Invalid password.
Password:
正确口令
Authentication successful.
tConsole>
```

达到错误次数上限后直接关闭连接。验证器抛出的异常按验证失败处理；验证前的输入不作为命令执行，也不会写入命令日志。

Java 客户端在连接前设置口令：

```java
try(TelClient client = new TelClient()){
        client.

setPassword(System.getenv("CONSOLE_PASSWORD"));
        client.

connectTo(new InetSocketAddress("127.0.0.1", 2180));
String result = client.sendCommand("help");
}
```

## Client 模式

使用 tConsole 的 Client 工具来连接 Telnet 服务端。

```java
static void main(String[] args) {
    try (TelClient client = new TelClient()) {
        client.connectTo(new InetSocketAddress("127.0.0.1", 8082));

        String result = client.sendCommand("get abc");
        ...

```

## Host 模式

充当命令工具包。

```java
static void main(String[] args) {
    HostTelService service = new HostTelService();
    service.addCommand("hello", new HelloWordExecutor());

    Reader input = new InputStreamReader(System.in);
    Writer output = new PrintWriter(System.out);
    telService.startAt(false, input, out
```

执行 main 方法后在控制台会看到如下输出，可以在控制台上注入命令。

```text
--------------------------------------------

Welcome to tConsole!

     login : Sun Oct 12 22:27:42 CST 2025 now. form Session
Tips: You can enter a 'help' or 'help -a' for more information.
use the 'exit' or 'quit' out of the console.
--------------------------------------------
tConsole>
```