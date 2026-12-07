/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Result of a chained {@link ProtoStackChain} execution, carrying data, final status, and any
 * unhandled error left on the chain.
 * <p>It replaces the raw {@code Object[]} return values previously used by methods such as
 * {@link ProtoStackChain#onRcv} and {@link ProtoStackChain#onSnd}, allowing child pipelines
 * (branches) to propagate errors and status back to the parent pipeline.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-06
 */
class ChainResult {
    private static final Object[]    EMPTY_DATA = new ByteBuf[0];
    public static final  ChainResult EMPTY      = new ChainResult(EMPTY_DATA, ProtoStatus.Next, null);
    private              Object[]    data;
    private final        ProtoStatus status;
    private final        Throwable   error;

    public ChainResult(Object[] data, ProtoStatus status, Throwable error) {
        this.data = data != null ? data : EMPTY_DATA;
        this.status = status != null ? status : ProtoStatus.Next;
        this.error = error;
    }

    public ProtoStatus getStatus() {
        return this.status;
    }

    public Throwable getError() {
        return this.error;
    }

    /** Returns the number of data items still held by this result without taking them. */
    public int dataSize() {
        return this.data.length;
    }

    /** Transfers all data to the caller and empties this result before any send or release callbacks. */
    public Object[] takeData() {
        Object[] result = this.data;
        this.data = EMPTY_DATA;
        return result;
    }

    /** Preserve an unhandled encoding failure while allowing already produced output to finish. */
    public <T> Future<T> completeSend(Future<T> transport) {
        if (this.error == null) {
            return transport;
        }

        Future<T> result = new BasicFuture<>();
        Throwable failure = this.error;
        transport.onFinal(done -> result.failed(failure));
        return result;
    }
}
