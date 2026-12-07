/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.StampedLock;
import net.hasor.cobble.ObjectUtils;

/**
 * Ring Buffer linked list.
 * Uses {@link StampedLock} for efficient read-write concurrency control.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
class BufferRing<T> {
    private final    AtomicInteger size;
    private final    StampedLock   lock;
    private volatile Node<T>       curNode;

    public BufferRing() {
        this.size = new AtomicInteger();
        this.lock = new StampedLock();
    }

    public int size() {
        return this.size.get();
    }

    public T find(int skip) {
        long stamp = this.lock.readLock();
        try {
            final Node<T> curNode = this.curNode;
            if (curNode == null) {
                return null;
            } else if (skip <= 0) {
                return curNode.data;
            } else {
                int i = skip <= this.size.get() ? skip : (skip % this.size.get());
                Node<T> visitorNode = curNode;
                T visitorData;

                do {
                    visitorNode = visitorNode.next;
                    visitorData = visitorNode.data;
                    i--;
                } while (i > 0);

                return visitorData;
            }
        } finally {
            this.lock.unlockRead(stamp);
        }
    }

    public T next() {
        long stamp = this.lock.readLock();
        try {
            final Node<T> curNode = this.curNode;
            if (curNode == null) {
                return null;
            } else {
                Node<T> nextNode = curNode.next;
                T nextData = nextNode.data;
                this.curNode = nextNode;
                return nextData;
            }
        } finally {
            this.lock.unlockRead(stamp);
        }
    }

    public void add(T data) {
        long stamp = this.lock.writeLock();
        try {
            Node<T> node = new Node<>();
            node.data = data;

            if (this.curNode == null) {
                node.next = node;
                this.curNode = node;
            } else {
                node.next = this.curNode.next;
                this.curNode.next = node;
                this.curNode = node;
            }

            this.size.incrementAndGet();
        } finally {
            this.lock.unlockWrite(stamp);
        }
    }

    public void remove(T data) {
        if (data == null) {
            return;
        }

        long stamp = this.lock.writeLock();
        try {
            if (this.curNode == null) {
                return;
            }

            final Node<T> startNode = this.curNode;
            Node<T> visitorNode = startNode;

            do {
                final Node<T> nextNode = visitorNode.next;
                if (nextNode == null) {
                    this.curNode = null;
                    this.size.set(0);
                    return;
                }

                final T nextData = nextNode.data;
                if (ObjectUtils.equals(nextData, data)) {
                    // Check if it's the last element
                    if (this.size.decrementAndGet() == 0) {
                        this.curNode = null;
                    } else {
                        visitorNode.next = nextNode.next;
                        if (nextNode == this.curNode) {
                            this.curNode = visitorNode;
                        }
                    }

                    nextNode.next = null;
                    nextNode.data = null;
                    break;
                } else {
                    visitorNode = nextNode;
                }
            } while (visitorNode != startNode);
        } finally {
            this.lock.unlockWrite(stamp);
        }
    }

    private static class Node<T> {
        private volatile Node<T> next;
        private volatile T       data;

        @Override
        public String toString() {
            return String.valueOf(this.data);
        }
    }
}
