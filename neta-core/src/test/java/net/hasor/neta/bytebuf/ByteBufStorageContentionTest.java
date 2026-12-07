/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.RandomUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ByteBufStorageContentionTest {
    private final List<Thread>        workers       = new ArrayList<>();
    private final List<AtomicBoolean> stopSignals   = new ArrayList<>();
    private final Queue<Throwable>    failures      = new ConcurrentLinkedQueue<>();
    static        boolean[]           randomBoolean = new boolean[1024];
    static        int[]               randomInt     = new int[1024];

    static {
        for (int i = 0; i < randomBoolean.length; i++) {
            randomBoolean[i] = RandomUtils.nextBoolean();
        }
        for (int i = 0; i < randomBoolean.length; i++) {
            randomInt[i] = RandomUtils.nextInt(1, 128);
        }
    }

    @Test
    public void performance_fullConflict() {
        PageChunkPool pool = new PageChunkPool(1234, 1, 7);

        AtomicBoolean exit = new AtomicBoolean(false);
        this.stopSignals.add(exit);
        AtomicLong allocCnt = new AtomicLong(0);
        Map<String, LinkedList<PageChunkSplit>> cacheMap = new ConcurrentHashMap<>();

        // test case
        for (int i = 0; i < 32; i++) {
            this.startWorker(() -> {
                AtomicInteger threadCnt = new AtomicInteger();
                String tName = Thread.currentThread().getName();
                LinkedList<PageChunkSplit> objects = new LinkedList<>();
                cacheMap.put(tName, objects);

                try {
                    while (!exit.get()) {
                        if (randomBoolean[threadCnt.incrementAndGet() % 1024]) {
                            PageChunkSplit pageList = pool.requestPages(randomInt[threadCnt.incrementAndGet() % 1024]);
                            if (pageList != null) {
                                allocCnt.incrementAndGet();
                                objects.add(pageList);
                            }
                        } else {
                            PageChunkSplit poll = objects.poll();
                            if (poll != null) {
                                poll.free();
                            }
                        }
                    }
                } finally {
                    for (PageChunkSplit split : objects) {
                        split.free();
                    }
                    objects.clear();
                }
            });
        }

        // print performance
        this.startWorker(() -> {
            long t = System.nanoTime();
            while (!exit.get()) {
                ThreadUtils.sleep(1000);
                long cntPerSec = perSecond(allocCnt.get(), t);
                System.out.println("alloc :" + allocCnt.get() + ", " + cntPerSec + "/s, hold: " + cacheMap.size());
            }
        });

        // Exercise concurrent allocation for two seconds; this is not a JMH result.
        ThreadUtils.sleep(2000);
        exit.set(true);
    }

    @Test
    public void performance_BufferRing() {
        final class GroupInt {
            private final String group;
            private final Long number;

            GroupInt(String group, Long number) {
                this.group = group;
                this.number = number;
            }

            @Override
            public String toString() {
                return String.valueOf(this.number);
            }

            public String getGroup() {
                return this.group;
            }

            public Long getNumber() {
                return this.number;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof GroupInt other
                    && java.util.Objects.equals(this.group, other.group)
                    && java.util.Objects.equals(this.number, other.number);
            }

            @Override
            public int hashCode() {
                int hash = java.util.Objects.hashCode(this.group);
                hash = 31 * hash + java.util.Objects.hashCode(this.number);
                return hash;
            }
        }
        BufferRing<GroupInt> ring = new BufferRing<>();

        AtomicBoolean exit = new AtomicBoolean(false);
        this.stopSignals.add(exit);
        Map<String, LinkedList<GroupInt>> cache = new ConcurrentHashMap<>();

        AtomicLong numbers = new AtomicLong(1);

        AtomicLong readPerformance = new AtomicLong(0);
        AtomicLong writePerformance = new AtomicLong(0);

        // write thread
        for (int i = 0; i < 1; i++) {
            int finalI = i;
            this.startWorker(() -> {
                Thread.currentThread().setName("write " + finalI);
                String tName = Thread.currentThread().getName();
                LinkedList<GroupInt> objects = new LinkedList<>();
                cache.put(tName, objects);

                AtomicInteger num = new AtomicInteger();
                while (!exit.get()) {
                    if (randomBoolean[num.incrementAndGet() % 1024]) {
                        GroupInt groupInt = new GroupInt(tName, numbers.incrementAndGet());
                        objects.add(groupInt);
                        ring.add(groupInt);
                        writePerformance.incrementAndGet();
                    } else if (objects.size() > 10) {
                        GroupInt poll = objects.poll();
                        if (poll != null) {
                            ring.remove(poll);
                            writePerformance.incrementAndGet();
                        }
                    }
                }
                for (GroupInt remaining : objects) {
                    ring.remove(remaining);
                }
                objects.clear();
            });
        }

        // read thread
        for (int i = 0; i < 32; i++) {
            int finalI = i;
            this.startWorker(() -> {
                Thread.currentThread().setName("read " + finalI);
                while (!exit.get()) {
                    ring.next();
                    readPerformance.incrementAndGet();
                }
            });
        }

        // print performance
        this.startWorker(() -> {
            long t = System.nanoTime();
            while (!exit.get()) {
                ThreadUtils.sleep(1000);
                long writePerSec = perSecond(writePerformance.get(), t);
                long readPerSec = perSecond(readPerformance.get(), t);

                System.out.println("read :" + readPerSec + "/s, write :" + writePerSec + "/s");
            }
        });
        ThreadUtils.sleep(2000);
        exit.set(true);
    }

    @Test
    public void performance_BufferPool() {
        BufferPool pool = new BufferPool(1, -1);
        for (int i = 0; i < 128; i++) {
            ByteBufTestResources.addHeapChunk(pool);
        }

        AtomicBoolean exit = new AtomicBoolean(false);
        this.stopSignals.add(exit);
        AtomicLong allocCnt = new AtomicLong(0);

        for (int i = 0; i < 64; i++) {
            this.startWorker(() -> {
                int num = 0;
                while (!exit.get()) {
                    Buffer buffer = pool.requestBuffer(randomInt[num++ % 1024], ByteBuffer::allocate);
                    if (buffer != null) {
                        allocCnt.incrementAndGet();
                        buffer.free();
                    }
                }
            });
        }

        // print performance
        this.startWorker(() -> {
            long t = System.nanoTime();
            while (!exit.get()) {
                ThreadUtils.sleep(1000);
                long perSec = perSecond(allocCnt.get(), t);
                System.out.println("allocCnt :" + allocCnt.get() + "/s, perSec :" + perSec + "/s");
            }
        });

        ThreadUtils.sleep(2000);
        exit.set(true);
    }

    private void startWorker(Runnable task) {
        Thread worker = ThreadUtils.daemonThread(false, task);
        worker.setUncaughtExceptionHandler((thread, error) -> this.failures.add(error));
        this.workers.add(worker);
        worker.start();
    }

    private static long perSecond(long count, long started) {
        long elapsed = Math.max(1L, System.nanoTime() - started);
        return (long) (count * (double) TimeUnit.SECONDS.toNanos(1) / elapsed);
    }

    @AfterEach
    public void stopAndCheckWorkers() throws InterruptedException {
        for (AtomicBoolean stop : this.stopSignals) {
            stop.set(true);
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (Thread worker : this.workers) {
            long remaining = deadline - System.nanoTime();
            if (remaining > 0) {
                worker.join(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
            }
            if (worker.isAlive()) {
                worker.interrupt();
                this.failures.add(new AssertionError("worker did not exit: " + worker.getName()));
            }
        }
        assertTrue(this.failures.isEmpty(), this.failures.toString());
    }
}
