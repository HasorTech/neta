/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.ownership;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 两个使用者分别持有一次引用，各自用完后释放一次。
 *
 * <pre>{@code
 * 1 -> retain -> 2 -> release -> 1 -> release -> freed
 * }</pre>
 */
public class ReferenceCountExample {
    public static void main(String[] args) throws Exception {
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8);
        try {
            System.out.println("创建后引用数=" + buf.refCnt());
            ByteBuf other = buf.retain();

            try {
                System.out.println("共享时引用数=" + other.refCnt());
            } finally {
                other.release();
            }
            System.out.println("第一个使用者退出后引用数=" + buf.refCnt());
        } finally {
            // 最后一次释放后不再访问 buf。
            System.out.println("已回收=" + buf.release());
        }
    }
}