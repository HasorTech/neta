/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.lang.management.ManagementFactory;

/**
 * Memory-budgeted striped pools, kept separate for heap and direct storage.
 * <p>Allow three chunks per stripe within half the corresponding memory limit.
 * This is a sizing policy, not a cap on application-owned allocations. If even
 * one stripe would exceed that allowance, the allocator uses unpooled storage.
 * <p>Direct sizing honors the JVM's MaxDirectMemorySize argument; HotSpot's
 * default follows the maximum heap. No internal VM API or Unsafe access is used.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 * @see BufferPool
 */
final class BufferPoolUtils {
    private static final int          PAGE_SIZE    = 4096;
    private static final int          TREE_HEIGHT  = 12;
    private static final long         CHUNK_BYTES  = (long) PAGE_SIZE << TREE_HEIGHT;
    private static final BufferPool[] HEAP_POOLS   = createPools(Runtime.getRuntime().maxMemory());
    private static final BufferPool[] DIRECT_POOLS = createPools(directMemoryLimit());

    private BufferPoolUtils() {
    }

    private static BufferPool[] createPools(long memoryLimit) {
        int count = (int) Math.min(Runtime.getRuntime().availableProcessors(), memoryLimit / CHUNK_BYTES / 6);
        BufferPool[] pools = new BufferPool[count];

        for (int i = 0; i < count; i++) {
            pools[i] = new BufferPool(PAGE_SIZE, -1, TREE_HEIGHT);
        }

        return pools;
    }

    static BufferPool getPool(ByteBufAllocator allocator) {
        BufferPool[] pools = allocator.isDirect() ? DIRECT_POOLS : HEAP_POOLS;
        return pools.length == 0 ? null : pools[(int) (Thread.currentThread().getId() % pools.length)];
    }

    private static long directMemoryLimit() {
        long limit = Runtime.getRuntime().maxMemory();
        String prefix = "-XX:MaxDirectMemorySize=";

        try {
            for (String arg : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
                if (arg.startsWith(prefix)) {
                    String value = arg.substring(prefix.length());
                    int shift = switch (Character.toLowerCase(value.charAt(value.length() - 1))) {
                        case 'k' -> 10;
                        case 'm' -> 20;
                        case 'g' -> 30;
                        case 't' -> 40;
                        default -> 0;
                    };
                    if (shift > 0) {
                        value = value.substring(0, value.length() - 1);
                    }
                    long bytes = Math.multiplyExact(Long.parseLong(value), 1L << shift);
                    limit = bytes > 0 ? bytes : Runtime.getRuntime().maxMemory();
                }
            }
        } catch (RuntimeException e) {
            // Unknown or inaccessible limits must not authorize large retained direct chunks.
            return 0;
        }
        return limit;
    }
}
