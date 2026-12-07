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
public class Http1ExpectationResponseOrderInteropTest extends Http1AggregationOrderInteropTestSupport {
    public Http1ExpectationResponseOrderInteropTest(String transport, boolean oneSlot, String firstVersion) throws Exception {
        super(transport, oneSlot, firstVersion);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void waitingContinuePreservesResponseOrder() throws Exception {
        verify(100, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void waitingTooLargePreservesResponseOrder() throws Exception {
        verify(413, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void waitingUnsupportedExpectationPreservesResponseOrder() throws Exception {
        verify(417, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optimisticContinuePreservesResponseOrder() throws Exception {
        verify(100, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optimisticTooLargePreservesResponseOrder() throws Exception {
        verify(413, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optimisticUnsupportedExpectationPreservesResponseOrder() throws Exception {
        verify(417, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedOptimisticRejectionKeepsShutdownOrdered() throws Exception {
        for (int attempt = 0; attempt < 8; attempt++) {
            verify(413, true);
        }
    }
}
