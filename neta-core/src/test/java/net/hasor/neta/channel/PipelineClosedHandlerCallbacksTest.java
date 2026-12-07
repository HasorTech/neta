/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import org.junit.jupiter.api.Test;

public class PipelineClosedHandlerCallbacksTest extends PipelineClosedHandlerTestSupport {
    @Test
    public void receiveExceptionDoesNotReenterClosedHandler() throws Exception {
        verifyErrorCallback(true, true);
    }

    @Test
    public void sendExceptionDoesNotReenterClosedHandler() throws Exception {
        verifyErrorCallback(false, true);
    }

    @Test
    public void openReceiveHandlerStillProcessesErrors() throws Exception {
        verifyErrorCallback(true, false);
    }

    @Test
    public void openSendHandlerStillProcessesErrors() throws Exception {
        verifyErrorCallback(false, false);
    }

    @Test
    public void receiveEventCloseStopsRemainingHandlers() throws Throwable {
        verifyEventClose(true);
    }

    @Test
    public void sendEventCloseStopsRemainingHandlers() throws Throwable {
        verifyEventClose(false);
    }
}
