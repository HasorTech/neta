/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.allocation;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.bytebuf.ByteBufUtils;

/**
 * 逐个申请和释放池化缓冲。活动字节数统计仍在使用的缓冲，池可以继续保留底层内存。
 *
 * <pre>{@code
 * [] -> [A] -> [A B] -> [A] -> []
 * }</pre>
 */
public class BufferPoolExample {
    public static void main(String[] args) throws Exception {
        ByteBufAllocator pool = ByteBufUtils.POOLED_HEAP_ALLOCATOR;
        print("初始  ", pool);
        try (ByteBuf a = pool.pooledBuffer(64)) {
            print("申请 A", pool);
            try (ByteBuf b = pool.pooledBuffer(128)) {
                print("申请 B", pool);
            }
            print("释放 B", pool);
        }
        print("释放 A", pool);
    }

    private static void print(String step, ByteBufAllocator pool) {
        ByteBufAllocatorMetric metric = pool.metric();
        System.out.printf("%s  活动分配=%d  活动字节=%d%n", step, metric.totalActiveAllocations(), metric.totalActiveBytes());
    }
}
