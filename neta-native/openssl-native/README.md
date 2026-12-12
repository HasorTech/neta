# OpenSSL TLS 和 DTLS

通过 `neta-core` 使用 `SslDuplex` 和 `SslConfig`。默认的 `SslProvider.AUTO`
优先使用可用且能处理当前配置的 `OpenSslContext`。 原生库缺失、与 JNI 不兼容，或使用显式 Java `SSLContext`、DTLS 1.3 等 OpenSSL 后端无法处理的配置时，自动使用 JSSE。选定后端后，握手和证书错误按原路径报告。 依赖 JSSE 从 PEM 或直接配置的本地身份推导对端信任的配置，也继续使用 JSSE。

```java
sslConfig.setProtocols(new String[] { SslProtocol.DTLS_v1_2 });
```

也可用 `sslConfig.setProvider(SslProvider.JSSE)` 固定 JSSE，或用
`sslConfig.setProvider(SslProvider.OPEN_SSL)` 要求使用 OpenSSL。后者会报告本地库加载失败。 OpenSSL 后端支持 TLS 1.2、TLS 1.3 和 DTLS 1.2。需要重协商时，在初始握手完成后从 pipeline 外部调用 `SslContext.renegotiate()`。用 `SslHandshakeEvent.isInitial()` 和
`isComplete()` 观察重协商结果。QUIC 沿用自身的 TLS 实现。

TLS 1.3 连接可在初始握手完成后从 pipeline 外调用 `SslContext.updateKeys()` 更新发送密钥。
此调用需要新版 OpenSSL JNI 桥（ABI 5）。对端收到 `KeyUpdate` 后更新接收密钥，应用继续使用原连接收发。
OpenSSL 在 INFO 日志中分别记录发送和接收密钥更新。

## 原生库和版本选择

加载顺序为 `-Dneta.openssl.native.library=/绝对路径/到JNI库`、JAR 中当前平台的
`neta_openssl`，然后是 `java.library.path` 上的同名 JNI 库。显式路径优先，路径 配置错误会直接使该 OpenSSL 后端不可用。系统的 `openssl` 命令不会参与选择。

随包发布的是动态链接的 JNI 桥。部署环境需要提供同一套兼容的 OpenSSL 3.x 动态库， 最低版本为 3.2。Linux 使用 `libssl.so.3` 和 `libcrypto.so.3`，macOS 使用
`libssl.3.dylib` 和 `libcrypto.3.dylib`，Windows x64 使用
`libssl-3-x64.dll` 和 `libcrypto-3-x64.dll`，鸿蒙应用也需要通过其进程的原生库搜索路径提供
`libssl.so.3` 和 `libcrypto.so.3`。

动态库由操作系统加载。在 Linux 可用 `LD_LIBRARY_PATH` 指定非标准安装目录，macOS 会搜索默认 Homebrew OpenSSL 3 目录，也可用 `DYLD_LIBRARY_PATH`，Windows 可在 启动 JVM 前将 DLL 目录加入 `PATH`。开发工具链中的 OpenSSL 动态库只用于链接和本地测试。

同一个 Java 类加载器首次探测后会缓存结果，更换原生库需重启进程。

构建方式见 [Neta 原生库构建](../../performance/neta-native-README.md)。

## 验证

```sh
LD_LIBRARY_PATH="$PWD/build/openssl-native/shared/3.5.10/linux-x86_64-gnu" \
  ./gradlew :neta-core:test --tests '*OpenSslPipelineTest' \
  -PopensslNativeLibraries=build/openssl-native/libraries -PopensslNativeRequired
```

上面的命令使用 Docker 构建产生的 Linux x86_64 glibc OpenSSL 动态库。`-PopensslNativeRequired`
让原生测试在 OpenSSL 不可用时报告失败。也可以通过
`-PopensslNativeLibrary=/绝对路径/到JNI桥` 测试单个桥。添加
`-PopensslPeerExecutable=/path/to/openssl` 启用独立 OpenSSL 对端验证。
