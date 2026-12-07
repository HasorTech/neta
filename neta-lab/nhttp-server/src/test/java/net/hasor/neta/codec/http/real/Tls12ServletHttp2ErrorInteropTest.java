/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.util.Collection;
import java.util.Collections;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class Tls12ServletHttp2ErrorInteropTest extends ServletHttp2ErrorInteropTest {

    public static Collection<Object[]> parameters() {
        return Collections.singletonList(new Object[] { "TLSv1.2" });
    }

    public Tls12ServletHttp2ErrorInteropTest(String transport) {
        super(transport);
    }
}
