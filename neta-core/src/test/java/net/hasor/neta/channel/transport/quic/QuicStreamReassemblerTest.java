/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import net.hasor.cobble.StringUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * QuicStreamReassembler 单元测试 — RFC 9000 §2.2 流数据乱序重组。
 * <p>
 * 因 {@link QuicStreamReassembler} 是包私有类，测试必须位于同包
 * {@code net.hasor.neta.channel.quic} 下。
 * <p>
 * 测试项（A3-1 ~ A3-5）：
 * <ul>
 *   <li>A3-1: 按序片段 — readContiguous() 一次性返回完整数据</li>
 *   <li>A3-2: 乱序片段 — 先到后半段，再到前半段，重组正确</li>
 *   <li>A3-3: 重复片段 — 相同 offset 不会导致数据重复</li>
 *   <li>A3-4: FIN 标记 — isFinReceived() / isComplete() 正确</li>
 *   <li>A3-5: 缓冲区溢出 — 超过 maxBufferSize 的片段被拒绝</li>
 * </ul>
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicStreamReassemblerTest {

    /** A3-1: 按序添加 3 个片段后，readContiguous() 一次性返回完整数据。 */
    @Test
    void mixedProtectionLevelsPreserveFirstAcceptedBytesAndFin() {
        var stream = new QuicStreamReassembler();
        byte[] payload = new byte[4098];
        Arrays.fill(payload, (byte) 7);
        assertTrue(stream.addFragment(4095, payload, 4095, 2, false, 8192, true));
        assertTrue(stream.addFragment(0, payload, 0, payload.length, true, 8192, false));
        assertTrue(stream.addFragment(4095, payload, 4095, 3, true, 8192, true));
        assertFalse(stream.nextIsEarly());
        assertEquals(4095, stream.readContiguous().length);
        assertTrue(stream.nextIsEarly());
        assertEquals(2, stream.readContiguous().length);
        assertFalse(stream.nextIsEarly());
        assertEquals(1, stream.readContiguous().length);
        assertTrue(stream.isComplete());
        assertFalse(stream.finIsEarly());
    }

    @Test
    public void testInOrderFragments() {
        QuicStreamReassembler r = new QuicStreamReassembler();
        r.addFragment(0, "Hello".getBytes(), false);
        r.addFragment(5, " ".getBytes(), false);
        r.addFragment(6, "World".getBytes(), false);
        byte[] result = r.readContiguous();
        assert result != null : "readContiguous must return data";
        assert StringUtils.equals("Hello World", new String(result)) : "Expected 'Hello World', got '" + new String(result) + "'";
    }

    /** A3-2: 先添加 offset=5 片段，再添加 offset=0 片段；readContiguous() 返回正确顺序数据。 */
    @Test
    public void testOutOfOrderReassembly() {
        QuicStreamReassembler r = new QuicStreamReassembler();
        // 先发后半段
        r.addFragment(5, "World".getBytes(), false);
        byte[] partial = r.readContiguous();
        assert partial == null : "Must not deliver with gap at offset 0";
        // 再发前半段
        r.addFragment(0, "Hello".getBytes(), false);
        byte[] result = r.readContiguous();
        assert result != null : "readContiguous must return data after gap filled";
        assert StringUtils.equals("HelloWorld", new String(result)) : "Expected 'HelloWorld', got '" + new String(result) + "'";
    }

    /** A3-3: 相同 offset 的片段添加两次；readContiguous() 数据不重复。 */
    @Test
    public void testDuplicateFragmentIgnored() {
        QuicStreamReassembler r = new QuicStreamReassembler();
        r.addFragment(0, "ABCD".getBytes(), false);
        r.addFragment(0, "ABCD".getBytes(), false); // duplicate
        byte[] result = r.readContiguous();
        assert result != null : "readContiguous must return data";
        assert result.length == 4 : "Data must not be duplicated, expected 4 bytes, got " + result.length;
        assert StringUtils.equals("ABCD", new String(result));
    }

    /** A3-4: 添加带 fin=true 的最终片段后，isFinReceived() = true。 */
    @Test
    public void testFinFlagSignalsStreamEnd() {
        QuicStreamReassembler r = new QuicStreamReassembler();
        r.addFragment(0, "data".getBytes(), false);
        assert !r.isComplete() : "Stream without FIN must still be open";
        r.addFragment(4, "end".getBytes(), true);
        assert !r.isComplete() : "Queued data must be delivered before completion";
        byte[] result = r.readContiguous();
        assert result != null;
        assert StringUtils.equals("dataend", new String(result));
        assert r.isComplete() : "Stream must be complete after FIN delivered";
    }

    /** A3-5: 填满默认 4 MiB 缓冲区，验证下一字节被拒绝。 */
    @Test
    public void testBufferOverflowRejects() {
        QuicStreamReassembler r = new QuicStreamReassembler();
        int limit = 4 * 1024 * 1024;
        boolean ok = r.addFragment(0, new byte[limit], false);
        assert ok : "Fragment within limit must be accepted";

        boolean rejected = r.addFragment(limit, new byte[1], false);
        assert !rejected : "Fragment exceeding maxBufferSize must be rejected";
    }

    @Test
    public void overlappingRetransmissionAtCapacityPreservesFirstBytes() {
        int limit = QuicStreamReassembler.PRIVATE_BUFFER_LIMIT;
        QuicStreamReassembler stream = new QuicStreamReassembler();
        byte[] original = new byte[limit - 1];
        Arrays.fill(original, (byte) 3);
        assertTrue(stream.addFragment(1, original, true));
        assertTrue(stream.addFragment(4090, new byte[8192], false));
        assertTrue(stream.addFragment(0, new byte[] { 42 }, false));
        ByteArrayOutputStream received = new ByteArrayOutputStream(limit);
        byte[] chunk;
        while ((chunk = stream.readContiguous()) != null) {
            received.writeBytes(chunk);
        }
        byte[] expected = new byte[limit];
        Arrays.fill(expected, (byte) 3);
        expected[0] = 42;
        assertArrayEquals(expected, received.toByteArray());
        assertTrue(stream.isComplete());
    }

    @Test
    public void partialOverlapThatExceedsBudgetLeavesHolesAndFinUntouched() {
        QuicStreamReassembler stream = new QuicStreamReassembler();
        byte[] bytes = { 0, 1, 2, 3, 4, 5, 6, 7 };
        assertTrue(stream.addFragment(2, bytes, 2, 3, false, 5));
        assertFalse(stream.addFragment(0, bytes, 0, 8, true, 5));
        assertNull(stream.readContiguous());
        assertTrue(stream.addFragment(0, bytes, 0, 5, false, 5));
        assertArrayEquals(Arrays.copyOf(bytes, 5), stream.readContiguous());
        assertFalse(stream.isComplete());
        assertTrue(stream.addFragment(3, bytes, 3, 5, true, 3));
        assertArrayEquals(Arrays.copyOfRange(bytes, 5, 8), stream.readContiguous());
        assertTrue(stream.isComplete());
    }

    @Test
    public void sparsePagesShareConnectionBudgetAndReleaseOnRetirement() {
        QuicStreamReassembler.PageBudget pages = new QuicStreamReassembler.PageBudget(2);
        QuicStreamReassembler first = new QuicStreamReassembler(pages);
        QuicStreamReassembler second = new QuicStreamReassembler(pages);
        byte[] one = { 7 };
        assertTrue(first.addFragment(4096, one, 0, 1, false, 16384));
        assertTrue(second.addFragment(8192, one, 0, 1, false, 16384));
        assertEquals(2, pages.used());
        assertFalse(first.addFragment(12288, one, 0, 1, true, 16384));
        assertEquals(2, pages.used());
        assertFalse(first.isComplete());
        assertTrue(first.addFragment(4096, one, 0, 1, false, 16384));
        first.close();
        assertEquals(1, pages.used());
        assertTrue(second.addFragment(12288, one, 0, 1, false, 16384));
        second.close();
        assertEquals(0, pages.used());
    }

    @Test
    public void deliveredPrefixReturnsPageBudgetForLaterData() {
        QuicStreamReassembler.PageBudget pages = new QuicStreamReassembler.PageBudget(1);
        QuicStreamReassembler stream = new QuicStreamReassembler(pages);
        byte[] fullPage = new byte[4096];
        assertTrue(stream.addFragment(0, fullPage, 0, fullPage.length, false, 8192));
        assertFalse(stream.addFragment(4096, new byte[] { 1 }, 0, 1, false, 8192));
        assertArrayEquals(fullPage, stream.readContiguous());
        assertEquals(0, pages.used());
        assertTrue(stream.addFragment(4096, new byte[] { 1 }, 0, 1, true, 8192));
        assertArrayEquals(new byte[] { 1 }, stream.readContiguous());
        assertEquals(0, pages.used());
        assertTrue(stream.isComplete());
    }

    @Test
    public void oneBytePerPageCannotExceedConnectionAllocationLimit() {
        QuicStreamReassembler.PageBudget pages = new QuicStreamReassembler.PageBudget(QuicStreamReassembler.CONNECTION_PAGE_LIMIT);
        QuicStreamReassembler stream = new QuicStreamReassembler(pages);
        byte[] one = { 1 };
        long receiveLimit = ((long) QuicStreamReassembler.CONNECTION_PAGE_LIMIT + 1) * 4096;
        for (int page = 0; page < QuicStreamReassembler.CONNECTION_PAGE_LIMIT; page++) {
            assertTrue(stream.addFragment((long) page * 4096, one, 0, 1, false, receiveLimit));
        }
        assertEquals(QuicStreamReassembler.CONNECTION_PAGE_LIMIT, pages.used());
        assertFalse(stream.addFragment((long) QuicStreamReassembler.CONNECTION_PAGE_LIMIT * 4096, one, 0, 1, false, receiveLimit));
        stream.close();
        assertEquals(0, pages.used());
    }

    @Test
    public void retiredReassemblerCannotReacquireConnectionPages() {
        QuicStreamReassembler.PageBudget pages = new QuicStreamReassembler.PageBudget(1);
        QuicStreamReassembler retired = new QuicStreamReassembler(pages);
        assertTrue(retired.addFragment(4096, new byte[] { 1 }, 0, 1, false, 8192));
        retired.close();
        assertEquals(0, pages.used());
        assertFalse(retired.addFragment(0, new byte[] { 2 }, 0, 1, true, 8192));
        assertEquals(0, pages.used());
        QuicStreamReassembler next = new QuicStreamReassembler(pages);
        assertTrue(next.addFragment(0, new byte[] { 3 }, 0, 1, true, 8192));
        assertArrayEquals(new byte[] { 3 }, next.readContiguous());
        next.close();
        assertEquals(0, pages.used());
    }
}
