/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.aggregation;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "transport={0}, oneSlot={1}, first={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ModeSwitchResponseOrderInteropTest extends Http1AggregationOrderInteropTestSupport {
    public Http1ModeSwitchResponseOrderInteropTest(String transport, boolean oneSlot, String firstVersion) throws Exception {
        super(transport, oneSlot, firstVersion);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void modeResetCannotDiscardAWaitingContinue() throws Exception {
        verify(100, false, true);
        verify(100, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void modeResetCannotDiscardAWaitingTooLargeResponse() throws Exception {
        verify(413, false, true);
        verify(413, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void modeResetCannotDiscardAWaitingExpectationFailure() throws Exception {
        verify(417, false, true);
        verify(417, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedModeEventsPreserveWaitingContinue() throws Exception {
        verify(100, false, true, true);
        verify(100, true, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedModeEventsPreserveWaitingTooLargeResponse() throws Exception {
        verify(413, false, true, true);
        verify(413, true, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedModeEventsPreserveWaitingExpectationFailure() throws Exception {
        verify(417, false, true, true);
        verify(417, true, true, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedPublicRejectedModeEventsPreserveWaitingContinue() throws Exception {
        verifyRoutedPublicReset(100);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedPublicRejectedModeEventsPreserveWaitingTooLargeResponse() throws Exception {
        verifyRoutedPublicReset(413);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedPublicRejectedModeEventsPreserveWaitingExpectationFailure() throws Exception {
        verifyRoutedPublicReset(417);
    }

    private void verifyRoutedPublicReset(int status) throws Exception {
        for (int depth = 1; depth <= 2; depth++) {
            verify(status, false, true, true, depth);
            verify(status, true, true, true, depth);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedWaitingContinueResumesWithoutAnyModeEvent() throws Exception {
        for (int depth = 1; depth <= 2; depth++) {
            verify(100, false, false, false, depth);
        }
    }
}
