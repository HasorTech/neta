/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "error={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpHeaderMutationReleaseFailureTest extends HttpHeaderReleaseFailureTestSupport {
    public HttpHeaderMutationReleaseFailureTest(boolean error) {
        super(error);
    }

    @Test
    public void removalFailureStillRemovesAndReleasesEveryDuplicate() {
        verifyMutation(false, false);
    }

    @Test
    public void replacementFailureStillReplacesAndReleasesEveryDuplicate() {
        verifyMutation(true, false);
    }

    @Test
    public void removalCallbackSeesCommittedStateAndKeepsNewFields() {
        verifyMutation(false, true);
    }

    @Test
    public void replacementCallbackSeesCommittedStateAndKeepsNewFields() {
        verifyMutation(true, true);
    }

    private void verifyMutation(boolean replace, boolean reenter) {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        OwnedText first = new OwnedText("first", null);
        OwnedText last = new OwnedText("last", () -> {
            if (reenter) {
                assertEquals(replace ? List.of("replacement") : List.of(), headers.getValues("Name"));

                headers.release();
                headers.addHeader("Name", "callback");
            }
            failRelease();
        });
        headers.addHeader("Name", first).addHeader("Untouched", "keep").addHeader("name", last);
        try {
            assertSame(this.failure, caught(() -> {
                if (replace) {
                    headers.setHeader("NAME", "replacement");
                } else {
                    headers.removeHeader("NAME");
                }
            }));
            assertEquals(1, first.releases);
            assertEquals(1, last.releases);
            assertEquals(reenter ? List.of("callback") : replace ? List.of("replacement") : List.of(), headers.getValues("Name"));
            if (!reenter) {
                assertEquals("keep", headers.getString("Untouched"));
            }
            headers.release();

            assertEquals(1, first.releases);
            assertEquals(1, last.releases);
        } finally {
            caught(headers::release);
            first.clean();
            last.clean();
        }
    }

    @Test
    public void replacementPublishesSensitivityBeforeAReleaseCallback() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders().addHeader("Name", "secret", true);
        OwnedText value = new OwnedText("last", () -> {
            headers.forEachHeader((name, text, sensitive) -> {
                assertEquals("NAME", name);
                assertEquals("replacement", text);
                assertTrue(sensitive);
            });
            failRelease();
        });
        headers.addHeader("name", value);
        try {
            assertSame(this.failure, caught(() -> headers.setHeader("NAME", "replacement")));
            assertEquals(1, headers.headerSize());
            assertEquals(1, value.releases);
        } finally {
            caught(headers::release);
            value.clean();
        }
    }
}
