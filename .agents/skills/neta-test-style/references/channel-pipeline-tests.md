# 通道与管线生命周期

先读 [NetManager](../../../../neta-core/src/main/java/net/hasor/neta/channel/NetManager.java) 的 `bind`、`connectSync` 或 `connectAsync`，沿当前传输和 `ProtoInitializer` 找到实际处理节点。明确场景要观察的是事件送达、数据消费、异步操作完成，还是资源最终释放。

## 按现象选用例

| 目标 | 观察点和已有用例 |
| --- | --- |
| 管线输入结束 | [PipelineDeferredInputCloseTest](../../../../neta-core/src/test/java/net/hasor/neta/channel/pipeline/PipelineDeferredInputCloseTest.java) 用虚拟通道验证 EOF 暂缓期间的结果及完成后的下游通知 |
| 分区排空与关闭 | [ProtoPartitionCloseDrainTest](../../../../neta-core/src/test/java/net/hasor/neta/channel/routing/ProtoPartitionCloseDrainTest.java) 在队列受限、持有视图和嵌套路由下控制消费进度，检查最后一条数据与终止事件的先后 |
| TCP 关闭 | [NetChannelCloseCompletionTest](../../../../neta-core/src/test/java/net/hasor/neta/channel/NetChannelCloseCompletionTest.java) 用回环套接字观察剩余字节与 FIN，再核对关闭 Future 的完成时机 |
| 缓冲区生命周期 | [ByteBuf](../../../../neta-core/src/main/java/net/hasor/neta/bytebuf/ByteBuf.java) 定义切片、引用和释放语义。[ByteBufAllocatorAccountingTest](../../../../neta-core/src/test/java/net/hasor/neta/bytebuf/ByteBufAllocatorAccountingTest.java) 展示如何核对分配与回收 |

`VrtChannel.receiveData` 适合精确控制消息边界。要验证 TCP 半关闭、内核发送、UDP 数据报或 TLS 关闭通知，应让真实对端读写并记录实际看到的结果。

## 一个延迟 EOF 场景

[SoInputCloseEvent](../../../../neta-core/src/main/java/net/hasor/neta/channel/SoInputCloseEvent.java) 为每个节点提供独立的输入结束通知。处理器在 `onEvent` 中对收到的事件调用 `defer()`，完成最后的输出后再完成返回的 Future。不要对复用信号 `INSTANCE` 或 `LOCAL` 调用 `defer()`，也不要用 `onEvent` 返回值或普通 `ProtoStatus` 推断异步收尾是否完成。

以下片段沿用 [PipelineInputCloseTestSupport](../../../../neta-core/src/test/java/net/hasor/neta/channel/pipeline/PipelineInputCloseTestSupport.java) 的 `deferredFixture`，展示已有场景的关键步骤。外层 Future 表示处理器已收到通知，内层 Future 控制该节点何时结束。

```java
@Test
@Timeout(10)
public void downstreamEofWaitsForDecoderCompletion() throws Throwable {
    CompletableFuture<CompletableFuture<Void>> notified = new CompletableFuture<>();
    AtomicInteger downstreamEnds = new AtomicInteger();
    List<Integer> received = new ArrayList<>();

    try (Fixture fixture = deferredFixture(notified, received, downstreamEnds)) {
        // 先送入数据，等解码器取得延迟完成的句柄。
        fixture.receive(7);
        var shutdown = fixture.channel.shutdownInput();
        var completion = notified.get(3, TimeUnit.SECONDS);
        assertEquals(List.of(7), received);
        assertFalse(shutdown.isDone());
        assertEquals(0, downstreamEnds.get());

        // 无需再读入数据，下游应在解码器收尾后收到一次 EOF。
        completion.complete(null);
        shutdown.get(3, TimeUnit.SECONDS);
        assertEquals(1, downstreamEnds.get());
        assertFalse(fixture.channel.isClose());
    }
}
```

强制关闭、延迟完成失败和并发关闭各自另设场景。用明确的进入、放行和完成信号重现交错，核对未完成操作如何结束、终止回调执行几次、其他分区是否可继续工作。

## 检查资源归属

沿接收、转发、排队、发送、失败和关闭追踪每份资源。区分借用、独立切片、额外持有的引用和已移交的消息。按对应 API 验证成功移交与拒绝后的释放责任。若使用分配器指标，先采集基线，等待本场景清理完成后再比较，并排除其他线程使用共享分配器造成的干扰。
