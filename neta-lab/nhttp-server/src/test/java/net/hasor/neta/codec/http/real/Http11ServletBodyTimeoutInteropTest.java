/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.util.Collection;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class Http11ServletBodyTimeoutInteropTest extends ServletBodyTimeoutInteropTest {

    public static Collection<Object[]> parameters() {
        return parameters("HTTP/1.1");
    }

    public Http11ServletBodyTimeoutInteropTest(String transport, String version) {
        super(transport, version);
    }
}
