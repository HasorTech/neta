/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.LineBasedFrameHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class LineBasedFrameHandlerTest {
    private       NetManager    neta;
    private final List<ByteBuf> delivered = new ArrayList<>();
    private       long          activeAllocations;
    private       long          activeBytes;

    @BeforeEach
    public void captureResources() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        this.activeBytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        this.neta = new NetManager();
    }

    @AfterEach
    public void verifyResources() throws Exception {
        try {
            this.neta.shutdown();
        } finally {
            for (ByteBuf frame : this.delivered)
                frame.release();
            this.delivered.clear();
        }
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "frame test retained buffers");
        assertEquals(this.activeBytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes(), "frame test retained bytes");
    }

    private void receive(Queue<ByteBuf> output, Object value) {
        ByteBuf frame = (ByteBuf) value;
        this.delivered.add(frame);
        output.offer(frame);
    }

    // ===========================================
    // stripDelimiter=true (default): delimiter should be STRIPPED
    // ===========================================

    @Test
    public void lineBasedFrame_1() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        // transfer channel
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        channel.receiveData(ByteBuf.wrap("abc".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.isEmpty();
        channel.receiveData(ByteBuf.wrap("\r\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc");
    }

    @Test
    public void lineBasedFrame_2() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        // transfer channel
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        channel.receiveData(ByteBuf.wrap("abc\r\n123".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc");
    }

    @Test
    public void lineBasedFrame_3() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        // transfer channel
        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        //
        channel.receiveData(ByteBuf.wrap("abc\r\n123".getBytes()));
        channel.receiveData(ByteBuf.wrap("\r\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "123");
    }

    // ===========================================
    // stripDelimiter=false: delimiter should be KEPT
    // ===========================================

    @Test
    public void lineBasedFrame_noStrip_1() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(Integer.MAX_VALUE, false));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("abc\r\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc\r\n");
    }

    @Test
    public void lineBasedFrame_noStrip_2() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(Integer.MAX_VALUE, false));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("abc\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc\n");
    }

    @Test
    public void lineBasedFrame_noStrip_multiLine() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(Integer.MAX_VALUE, false));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("abc\r\n123\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc\r\n");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "123\n");
    }

    // ===========================================
    // \n only delimiter (no \r)
    // ===========================================

    @Test
    public void lineBasedFrame_lf_only() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("abc\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc");
    }

    @Test
    public void lineBasedFrame_lf_only_multiLine() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("abc\n123\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "abc");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "123");
    }

    // ===========================================
    // mixed \n and \r\n delimiters
    // ===========================================

    @Test
    public void lineBasedFrame_mixedDelimiters() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("aaa\r\nbbb\nccc\r\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 3;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "aaa");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "bbb");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "ccc");
    }

    // ===========================================
    // empty line
    // ===========================================

    @Test
    public void lineBasedFrame_emptyLine_crlf() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("\r\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "");
    }

    @Test
    public void lineBasedFrame_emptyLine_lf() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "");
    }

    // ===========================================
    // maxLength exceeded
    // ===========================================

    @Test
    public void lineBasedFrame_maxLength_exceeded_incomplete() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(5));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // send 10 bytes without line ending, exceeds maxLength=5
        // the handler throws TooLongFrameException internally, no data produced
        channel.receiveData(ByteBuf.wrap("1234567890".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.isEmpty();
    }

    @Test
    public void lineBasedFrame_maxLength_exceeded_complete() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(5));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // send a complete line that exceeds maxLength=5
        // the handler throws TooLongFrameException internally, no data produced
        channel.receiveData(ByteBuf.wrap("1234567890\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.isEmpty();
    }

    @Test
    public void lineBasedFrame_maxLength_withinLimit() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(5));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // send a line within maxLength=5
        channel.receiveData(ByteBuf.wrap("12345\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "12345");
    }

    // ===========================================
    // fragmented data across multiple receives
    // ===========================================

    @Test
    public void lineBasedFrame_fragmented_byteByByte() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // send byte by byte
        for (byte b : "hello\n".getBytes()) {
            channel.receiveData(ByteBuf.wrap(new byte[] { b }));
            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        }
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "hello");
    }

    @Test
    public void lineBasedFrame_multipleLines_singleBuffer() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("line1\nline2\nline3\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 3;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "line1");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "line2");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "line3");
    }

    @Test
    public void lineBasedFrame_noLineEnding() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // no line ending, so no output
        channel.receiveData(ByteBuf.wrap("hello".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.isEmpty();
    }

    @Test
    public void lineBasedFrame_maxLength_constructor() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(10));
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        channel.receiveData(ByteBuf.wrap("1234567890\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "1234567890");
    }

    // Regression test: when multiple buffers are queued and the first buffer is fully consumed
    // by line extraction, the second buffer's data must not be lost.
    // This verifies the fix for the peekArray reuse bug where stale buffer references
    // caused incorrect skipMessage calls leading to data loss.
    @Test
    public void lineBasedFrame_multiBuffer_firstFullyConsumed_noDataLoss() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // buf0 = "aaa\n" (fully consumed after first line extraction)
        // buf1 = "bbb\nccc\n" (contains two more lines)
        // All 3 lines must be extracted without data loss
        channel.receiveData(ByteBuf.wrap("aaa\n".getBytes()), ByteBuf.wrap("bbb\nccc\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 3 : "expected 3 lines but got " + rcvData.size();
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "aaa");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "bbb");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "ccc");
    }

    // Regression test: multiple buffers where each buffer contains exactly one complete line.
    // After consuming buffer 0, the handler must correctly re-peek and process buffer 1.
    @Test
    public void lineBasedFrame_multiBuffer_eachOneCompleteLine() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // Each buffer is exactly one line; the first buffer is fully consumed each iteration
        channel.receiveData(ByteBuf.wrap("first\n".getBytes()), ByteBuf.wrap("second\n".getBytes()), ByteBuf.wrap("third\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 3 : "expected 3 lines but got " + rcvData.size();
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "first");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "second");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "third");
    }

    // ====================================================
    // Cross-buffer \r\n: \r at end of one buffer, \n at start of next
    // ====================================================

    @Test
    public void lineBasedFrame_crossBuffer_crLf_stripDelimiter() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler()); // stripDelimiter=true
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // \r at end of buf0, \n at start of buf1
        channel.receiveData(ByteBuf.wrap("hello\r".getBytes()), ByteBuf.wrap("\nworld\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2 : "expected 2 but got " + rcvData.size();
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "hello");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "world");
    }

    @Test
    public void lineBasedFrame_crossBuffer_crLf_keepDelimiter() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler(Integer.MAX_VALUE, false)); // stripDelimiter=false
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // \r at end of buf0, \n at start of buf1 - delimiter should be preserved
        channel.receiveData(ByteBuf.wrap("hello\r".getBytes()), ByteBuf.wrap("\nworld\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2 : "expected 2 but got " + rcvData.size();
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "hello\r\n");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "world\n");
    }

    @Test
    public void lineBasedFrame_crossBuffer_crLf_emptyLine() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // Empty line with \r\n split across buffers
        channel.receiveData(ByteBuf.wrap("\r".getBytes()), ByteBuf.wrap("\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1 : "expected 1 but got " + rcvData.size();
        assert rcvData.poll().asByteArray().length == 0; // empty line
    }

    @Test
    public void lineBasedFrame_crossBuffer_crLf_threeBuffers() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // Content split across 3 buffers: "hel" + "lo\r" + "\nworld\n"
        channel.receiveData(ByteBuf.wrap("hel".getBytes()), ByteBuf.wrap("lo\r".getBytes()), ByteBuf.wrap("\nworld\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2 : "expected 2 but got " + rcvData.size();
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "hello");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "world");
    }

    @Test
    public void lineBasedFrame_crossBuffer_crLf_multipleLines() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // Two lines, both with cross-buffer \r\n
        channel.receiveData(ByteBuf.wrap("aa\r".getBytes()), ByteBuf.wrap("\nbb\r".getBytes()), ByteBuf.wrap("\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 2 : "expected 2 but got " + rcvData.size();
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "aa");
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "bb");
    }

    @Test
    public void lineBasedFrame_noCrossBuffer_bareCarriageReturn() throws Throwable {
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new LineBasedFrameHandler());
        }, VrtSoConfig.asDefault());

        Queue<ByteBuf> rcvData = new ArrayDeque<>();
        channel.subscribe(d -> d.isSuccess() && d.isInbound(), d -> receive(rcvData, d.getData()));

        // Bare \r is NOT a line ending; it should be treated as content
        channel.receiveData(ByteBuf.wrap("hello\rworld\n".getBytes()));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert rcvData.size() == 1;
        assert StringUtils.equals(new String(rcvData.poll().asByteArray()), "hello\rworld");
    }
}
