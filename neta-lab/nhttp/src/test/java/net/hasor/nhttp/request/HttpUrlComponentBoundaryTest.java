/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.request;
import java.util.Arrays;
import java.util.Collection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ParameterizedClass(autoCloseArguments = false, name = "component={0}, input={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpUrlComponentBoundaryTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "scheme", "http://other.test" }, { "scheme", "http?query" }, { "scheme", "http#fragment" }, { "scheme", "http/path" }, { "host", "example.test/path" }, { "host", "example.test?query" }, { "host", "example.test#fragment" }, { "host", "name@example.test" }, { "host", "//example.test" }, { "host", "example.test?" }, { "path", "one?query" }, { "path", "one#fragment" }, { "path", "one/two" }, { "name", "one&two" }, { "name", "one=value" }, { "name", "one#fragment" }, { "value", "one&two=value" }, { "value", "one#fragment" } });
    }

    private final String component;
    private final String input;

    public HttpUrlComponentBoundaryTest(String component, String input) {
        this.component = component;
        this.input = input;
    }

    @Test
    public void rawDelimitersCannotEscapeTheirComponent() {
        HttpUrl.Builder builder = HttpUrl.builder("http://example.test/base?keep=1");
        assertThrows(IllegalArgumentException.class, () -> {
            switch (this.component) {
                case "scheme":
                    builder.scheme(this.input);
                    break;
                case "host":
                    builder.host(this.input);
                    break;
                case "path":
                    builder.addEncodedPathSegment(this.input);
                    break;
                case "name":
                    builder.addEncodedQueryParameter(this.input, "value");
                    break;
                default:
                    builder.addEncodedQueryParameter("name", this.input);
                    break;
            }
            builder.build();
        });
    }
}
