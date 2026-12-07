/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import org.junit.jupiter.api.Test;

public class PipelineClosedHandlerRecoveryTest extends PipelineClosedHandlerTestSupport {
    @Test
    public void writableRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false);
    }

    @Test
    public void explicitRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(true);
    }

    @Test
    public void routedWritableRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "route");
    }

    @Test
    public void routedExplicitRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(true, "route");
    }

    @Test
    public void partitionWritableRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "partition");
    }

    @Test
    public void partitionExplicitRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(true, "partition");
    }

    @Test
    public void nestedWritableRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "nested");
    }

    @Test
    public void nestedExplicitRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(true, "nested");
    }

    @Test
    public void sendRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "root", false);
    }

    @Test
    public void routedSendRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "route", false);
    }

    @Test
    public void partitionSendRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "partition", false);
    }

    @Test
    public void nestedSendRecoveryDoesNotReenterClosedHandlers() throws Exception {
        verify(false, "nested", false);
    }
}
