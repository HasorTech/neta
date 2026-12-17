# ByteBuf 示例

包名前缀 `net.neta.example.bytebuf`。每个示例用本地数据演示一种缓冲区操作。

| 场景 | 子包 | 要解决的问题 |
| --- | --- | --- |
| [分配与容量](#分配与容量) | `allocation` | 选择堆内、直接或池化缓冲，处理扩容和上限 |
| [读写进度](#读写进度) | `index` | 提交写入、试读半包、回退或复用空间 |
| [二进制字段](#二进制字段) | `binary` | 处理字节序、无符号数和长度前缀 |
| [文本和边界](#文本和边界) | `text` | 识别行尾、分隔符和 UTF-8 字节长度 |
| [共享、复制与释放](#共享复制与释放) | `ownership` | 判断切片是否共享数据、由谁释放引用 |
| [多段数据](#多段数据) | `composite` | 从多个分片中读取一个字段 |
| [接收队列视图](#接收队列视图) | `queue` | 跨队列消息读取，控制何时出队 |
| [数组与流](#数组与流) | `io` | 与数组、ByteBuffer、通道和数据流交换数据 |
| [环形缓冲与临时文件](#环形缓冲与临时文件) | `storage` | 循环利用固定空间，或把大块数据写入临时文件 |

## 分配与容量

包名 `net.neta.example.bytebuf.allocation`。比较分配、包装数组和扩容时的可读写空间。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [AllocateExample](src/main/java/net/neta/example/bytebuf/allocation/AllocateExample.java) | `heapBuffer`、`directBuffer`、`wrap` | 新分配的缓冲可读 0 字节，包装数组后可直接读取。 |
| [WrapArrayExample](src/main/java/net/neta/example/bytebuf/allocation/WrapArrayExample.java) | `wrap(bytes, true)` | 把已有数组交给缓冲写入，在原数组中看到 ABC。 |
| [GrowthExample](src/main/java/net/neta/example/bytebuf/allocation/GrowthExample.java) | `heapBuffer(initial, max)` | 初始容量为 64，写入 512 字节后比较容量和剩余可写量。 |
| [CapacityLimitExample](src/main/java/net/neta/example/bytebuf/allocation/CapacityLimitExample.java) | `writableBytes` | 写满后追加一个字节，观察异常和原有数据。 |
| [BufferPoolExample](src/main/java/net/neta/example/bytebuf/allocation/BufferPoolExample.java) | `pooledBuffer`、`metric` | 依次申请和释放两个池化缓冲，观察活动分配数和活动字节数。 |

## 读写进度

包名 `net.neta.example.bytebuf.index`。观察预览、提交和回退如何改变读写位置。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [ReadWriteExample](src/main/java/net/neta/example/bytebuf/index/ReadWriteExample.java) | `markWriter` | 写入整数 42，提交后才能读到这 4 个字节。 |
| [PeekExample](src/main/java/net/neta/example/bytebuf/index/PeekExample.java) | `getUInt8`、`readUInt8` | 预览长度不移动读指针，读取长度会推进指针。 |
| [ReaderIndexExample](src/main/java/net/neta/example/bytebuf/index/ReaderIndexExample.java) | `markReader`、`resetReader` | 首批只有 AB，正文不足时连同长度字段回退，补入 C 再解析。 |
| [WriterRollbackExample](src/main/java/net/neta/example/bytebuf/index/WriterRollbackExample.java) | `resetWriter` | 已提交的 A 保留，撤回 X 后写入 B。 |
| [FlushExample](src/main/java/net/neta/example/bytebuf/index/FlushExample.java) | `flush` | 消费 A 并追加 C，一次提交后只剩 BC。 |
| [DiscardReadBytesExample](src/main/java/net/neta/example/bytebuf/index/DiscardReadBytesExample.java) | `discardReadBytes` | 将未读的 CD 移到起始位置，继续追加 EF。 |
| [ClearExample](src/main/java/net/neta/example/bytebuf/index/ClearExample.java) | `clear` | 同时丢弃未读和未提交的内容，复用缓冲。 |

## 二进制字段

包名 `net.neta.example.bytebuf.binary`。按字节序和字段宽度读写数值。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [ByteOrderExample](src/main/java/net/neta/example/bytebuf/binary/ByteOrderExample.java) | `order` | 同一组字节 01 02，按大端和小端分别解读。 |
| [UnsignedExample](src/main/java/net/neta/example/bytebuf/binary/UnsignedExample.java) | `readUInt8`、`readUInt16`、`readUInt32` | 最高位为 1 时，对比有符号和无符号读数。 |
| [Int24Example](src/main/java/net/neta/example/bytebuf/binary/Int24Example.java) | `writeInt24`、`readUInt24` | 用三个字节保存 RGB，下一字节留给透明度。 |
| [FixedWidthExample](src/main/java/net/neta/example/bytebuf/binary/FixedWidthExample.java) | `writeInt64`、`writeFloat32`、`writeFloat64` | 按固定宽度读写一条采样记录。 |
| [LengthPrefixExample](src/main/java/net/neta/example/bytebuf/binary/LengthPrefixExample.java) | `skipWritableBytes`、`setInt16` | 预留两字节，写完正文回填长度，观察写指针。 |

## 文本和边界

包名 `net.neta.example.bytebuf.text`。从字节流中识别字符、行尾和分隔符。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [Utf8LengthExample](src/main/java/net/neta/example/bytebuf/text/Utf8LengthExample.java) | `writeString`、`readString` | 按 UTF-8 字节数读取中文，比较字符数与字节数。 |
| [ReadLineExample](src/main/java/net/neta/example/bytebuf/text/ReadLineExample.java) | `hasLine`、`expectLine`、`readLine` | CR 和 LF 分两次到达时，何时可以读出一行？ |
| [LineBufferExample](src/main/java/net/neta/example/bytebuf/text/LineBufferExample.java) | `readLineBuffer` | 按行提取二进制字段，单独关闭返回的缓冲。 |
| [DelimiterExample](src/main/java/net/neta/example/bytebuf/text/DelimiterExample.java) | `expect`、`readExpect` | 限制扫描范围，找到双字节分隔符后读出字段。 |
| [LastDelimiterExample](src/main/java/net/neta/example/bytebuf/text/LastDelimiterExample.java) | `expectLast`、`readExpectLast` | 按最后一个点拆分文件名和扩展名。 |
| [DigitPrefixExample](src/main/java/net/neta/example/bytebuf/text/DigitPrefixExample.java) | `ByteSet.matchingPrefix` | 读出 120ms 中连续的数字前缀。 |
| [AsciiMatchExample](src/main/java/net/neta/example/bytebuf/text/AsciiMatchExample.java) | `equalsAsciiIgnoreCase` | 忽略大小写比较 ASCII 命令名，保留读指针。 |
| [StringViewExample](src/main/java/net/neta/example/bytebuf/text/StringViewExample.java) | `StringView.request`、`resolve` | 从读取首字符到生成完整字符串，观察引用数。 |

## 共享、复制与释放

包名 `net.neta.example.bytebuf.ownership`。对照切片与副本的数据变化和释放时机。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [ReferenceCountExample](src/main/java/net/neta/example/bytebuf/ownership/ReferenceCountExample.java) | `retain`、`release` | 两个持有者分别释放一次，观察最后一次 release 的返回值。 |
| [SliceExample](src/main/java/net/neta/example/bytebuf/ownership/SliceExample.java) | `slice` | 创建切片后关闭原缓冲，继续读取切片。 |
| [CopyExample](src/main/java/net/neta/example/bytebuf/ownership/CopyExample.java) | `copy` | 修改原数组，比较切片与副本的内容。 |
| [ReadOnlyExample](src/main/java/net/neta/example/bytebuf/ownership/ReadOnlyExample.java) | `asReadOnly` | 写入被拒绝，读指针仍与原缓冲共享。 |
| [SliceOffExample](src/main/java/net/neta/example/bytebuf/ownership/SliceOffExample.java) | `sliceOff` | 切走 ID，原缓冲只保留正文 ABC。 |

## 多段数据

包名 `net.neta.example.bytebuf.composite`。从多个分片读取完整字段，回收已消费的分片。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [BatchSizeExample](src/main/java/net/neta/example/bytebuf/composite/BatchSizeExample.java) | `ByteBufUtils.readableBytes` | 先判断分片是否已凑够一帧，最后统一释放。 |
| [CompositeExample](src/main/java/net/neta/example/bytebuf/composite/CompositeExample.java) | `addComponent` | 四字节整数分两段到达，直接读出 42。 |
| [DiscardComponentExample](src/main/java/net/neta/example/bytebuf/composite/DiscardComponentExample.java) | `discardReadBytes`、`decompose` | 读完第一段后，观察保留的组件。 |

## 接收队列视图

包名 `net.neta.example.bytebuf.queue`。跨消息读取数据，比较立即提交和延迟出队。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [QueueRefreshExample](src/main/java/net/neta/example/bytebuf/queue/QueueRefreshExample.java) | `refresh` | 数据入队后让已有视图看到新的 LF。 |
| [QueueCommitExample](src/main/java/net/neta/example/bytebuf/queue/QueueCommitExample.java) | `markReader` | 跨两条消息读走 ABC，提交后第二条消息只剩 D。 |
| [DeferredCommitExample](src/main/java/net/neta/example/bytebuf/queue/DeferredCommitExample.java) | `markReaderDeferred` | 先设置回退点，重读第二行后一次性出队。 |

## 数组与流

包名 `net.neta.example.bytebuf.io`。在缓冲区、数组、NIO 通道和流之间传递字节。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [ArrayRangeExample](src/main/java/net/neta/example/bytebuf/io/ArrayRangeExample.java) | `writeBytes`、`readBytes` | 将数组指定范围的字节读到另一数组的指定位置。 |
| [DrainBytesExample](src/main/java/net/neta/example/bytebuf/io/DrainBytesExample.java) | `ByteBufUtils.toBytes` | 跳过头部，取出剩余正文并观察读指针。 |
| [BufferTransferExample](src/main/java/net/neta/example/bytebuf/io/BufferTransferExample.java) | `getBuffer`、`readBuffer` | 将两个字节传给目标缓冲，比较源缓冲的剩余长度。 |
| [WrapByteBufferExample](src/main/java/net/neta/example/bytebuf/io/WrapByteBufferExample.java) | `ByteBuf.wrap` | 只包装 ByteBuffer 的剩余区域。 |
| [ByteChannelExample](src/main/java/net/neta/example/bytebuf/io/ByteChannelExample.java) | `write`、`read` | 用容量为 2 的目标分两次读走 ABC。 |
| [DataStreamExample](src/main/java/net/neta/example/bytebuf/io/DataStreamExample.java) | `ByteBufOutputStream`、`ByteBufInputStream` | 用数据流写入编号和名称，按顺序读回。 |
| [AutoFlushExample](src/main/java/net/neta/example/bytebuf/io/AutoFlushExample.java) | `ByteBufOutputStream(buf, 3)` | 达到阈值自动提交，末尾不足三个字节时手动刷新。 |
| [StreamOwnershipExample](src/main/java/net/neta/example/bytebuf/io/StreamOwnershipExample.java) | `ByteBufInputStream(buf, true)` | 流关闭时归还一份引用，原持有者继续读。 |

## 环形缓冲与临时文件

包名 `net.neta.example.bytebuf.storage`。比较固定空间复用和超出内存阈值后的文件读写。

| 示例 | 主要 API | 观察重点 |
| --- | --- | --- |
| [RingBufferExample](src/main/java/net/neta/example/bytebuf/storage/RingBufferExample.java) | `ringHeapBuffer` | 容量固定为 4，读走 AB 并提交后再写 EF，按顺序读出 CDEF。 |
| [SwapFileExample](src/main/java/net/neta/example/bytebuf/storage/SwapFileExample.java) | `swapFile`、`isFileMode` | 超过内存阈值后查看临时文件，关闭后确认文件已删除。 |
| [SwapSegmentExample](src/main/java/net/neta/example/bytebuf/storage/SwapSegmentExample.java) | `getActiveSegmentCount`、`getAbsoluteBase` | 消费并提交一个完整段，观察段数和起始位置。 |
| [MappedFileExample](src/main/java/net/neta/example/bytebuf/storage/MappedFileExample.java) | `swapFileDirect` | 通过内存映射读出跨两个文件段的整数。 |
