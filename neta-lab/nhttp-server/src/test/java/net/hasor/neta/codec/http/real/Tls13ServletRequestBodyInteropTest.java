/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.util.Arrays;
import java.util.Collection;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class Tls13ServletRequestBodyInteropTest extends ServletRequestBodyInteropTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TLSv1.3", false }, new Object[] { "TLSv1.3", true });
    }

    public Tls13ServletRequestBodyInteropTest(String transport, boolean http2) {
        super(transport, http2);
    }
}
