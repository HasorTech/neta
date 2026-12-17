---
name: neta-package-naming-review
description: 审查或重构 Neta Java 模块、包结构、类型命名、依赖方向和可见性。适用于分包、并包、迁包、批量改名及职责归属审查，尤其是判断包可见成员是否暴露了职责划分问题。
---

# Neta 分包与命名审查

让包表达稳定职责，让类型名说明对象、阶段和方向。按用户指定的模块、根包和任务范围工作。只要求分析时，给出证据和方案，保留代码原状。

## 从入口还原职责

- 查看工作区已有改动，保留无关修改。读 `settings.gradle`、相关 `build.gradle`、`module-info.java` 和已有的 `package-info.java`，区分 Gradle 工程、Java 包、模块导出和最终 JAR。
- 从实际入口追到实现，记录谁创建、谁持有、谁调用、谁关闭，跟踪收发方向、异常和资源释放。将生产引用与测试、示例和性能工程的使用分开，后者可帮助识别兼容影响。
- 批量迁移前列出当前类型、职责、调用者、建议包名和类名、可见性及依据，画出目标依赖方向。区分现有约束、已发现的问题和改进建议。

以下是定位入口的例子，审查时按当前源码核对。包名省略 `net.hasor.neta.` 前缀。

| 范围 | 重点核对 |
| --- | --- |
| `neta-core` | `bytebuf` 管理缓冲区，`channel` 包含通道与协议栈，`channel.transport.*` 实现具体传输，`codec` 包含通用编解码、字符串和 SSL。 |
| `neta-codec-http`、`neta-codec-net` | 两者各自依赖 core。前者承载 `codec.http` 下的 HTTP、WebSocket 等实现，后者承载 `codec.net` 下的 MQTT、NTP。避免 core 反向依赖上层协议。 |
| `neta-native`、`neta-all` | `native-openssl`、`native-udp` 的 Java 适配器打入 core，原生库取决于构建配置。`neta-all` 聚合 core 和两个协议模块，检查其 `shadowJar` 与独立模块的打包差异。 |

传输审查可从 `NetManager.bind` 和 `connectAsync` 追到 `findProvider`。这里直接创建并缓存具体的 `AsyncChannelProvider`，再由它创建服务端或客户端通道。关闭时再追到 `provider.shutdown()`。不能从 `Provider` 后缀推断使用了 `ServiceLoader`。

协议审查可从 `HttpBoot.server().http2().onHttp(...).build()` 追到私有 `Pipeline.config` 的 HTTP/2 分支。入站时 `Http2FrameDuplex` 将 `ByteBuf` 解为 `Http2Frame`，`Http2ObjectDuplex` 再转为 `HttpObject`，出站时顺序相反。由此区分组装、帧处理和对象转换。

## 分包与命名

1. 同类事情放在一起。按职责、生命周期和资源所有权划分，先找已有归属。例如 HTTP 字段值的词法规则集中在 `headers.HttpFieldSyntax`，流和消息体状态随负责校验或编解码的实现维护。涉及状态转移时参阅 [$neta-state-review](../neta-state-review/SKILL.md)。
2. 区分公开契约、组装和具体实现。减少反向引用与循环依赖。平级实现确需共享时，提取双方都能依赖的最小契约或无状态逻辑。不要为单个实现把专用模型移入基础包。
3. 每个包应能用一句话说明职责。避免按文件数量、改造步骤或宽泛后缀分包。检查 `internal`、`common`、`utils` 等包内的类型是否各有明确归属。薄包装可并回所有者，保留有独立状态、并发边界、资源或扩展契约的类型。
4. 从实际职责选择协议、版本、操作对象、方向和角色，只保留能消除歧义的部分。对照同层类型核对前后缀，例如 `HttpRequestDecoder`、`HttpResponseEncoder` 表达消息和方向，`Http2FrameDuplex` 表达版本、层次和双向处理。遇到模糊的 `Helper`、`Support`、`Manager` 或过长的组合名，先查是否承担了多项职责。

## 可见性逐项审查

- 优先 `private`。只有一个所有者使用的实现细节可留在其私有方法或私有嵌套类中，例如 `HttpBoot.Pipeline`。
- 逐项列出范围内包可见的类型、构造器、字段和方法及其生产调用者。检查调用者是否越过所有者读写状态、代行校验或释放资源，是否因职责拆散才需要互访。优先把行为归还所有者，能收窄的改为私有。确需同包协作时说明各方职责和保留依据。
- 区分 Java `public`、模块 `exports`、用户 API 和扩展 SPI。父包与子包没有特殊访问权。跨包协作保留最小必要接口，`protected` 用于有意提供的子类扩展点。收窄既有 API 前检查下游源码和二进制兼容性。
- 不为测试扩大权限或新增生产访问器。若只有测试使用，先从已有行为入口验证，再按 [$neta-test-style](../neta-test-style/SKILL.md) 调整测试。

## 实施与验证

1. 获准修改后，按目标依赖关系分批调整契约、实现和组装。同步包声明、导入、模块描述符、相关包说明、配置、反射类名、测试、示例和文档。用 `rg` 检查旧包名和类名，删除失去用途的桥接或类型前排查间接加载。
2. 按实际注册方式检查 SPI。有服务发现时核对 `META-INF/services`、`uses/provides`、提供者构造契约与 JAR 内容，并从真实入口验证加载。移动 JNI 类型或改名时，同时核对 C 端 `Java_net_hasor_neta_*` 符号、导出表、库资源路径和加载代码。
3. 编译受影响模块并运行定向测试。改动公共契约、SPI 或组装时验证依赖方。涉及打包或 JNI 时检查相应产物及实际加载路径。
4. 交付时说明最终包结构、依赖方向、重要迁移与保留理由、可见性和兼容影响。分开报告编译、测试、产物检查、原生加载和真实对端验证的结果，标明未验证范围。
