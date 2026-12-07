/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;

/**
 * Low-level factory for allocating raw {@link java.nio.ByteBuffer} instances.
 * {@link ByteBufAllocator} extends this factory. The pool uses it to allocate
 * a chunk or an oversized standalone buffer with the allocator's storage policy.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 * @see ByteBufAllocator
 * @see BufferCleaner
 */
public interface BufferAllocator {
    /** Creates a ByteBuffer with the requested capacity. */
    ByteBuffer jvmBuffer(int capacity);
}
