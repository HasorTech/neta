/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.StringUtils;
import net.hasor.nhttp.server.internal.MockServletRequest;
import net.hasor.nhttp.server.internal.MockServletResponse;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link HttpServlet}.
 */
public class HttpServletTest {

    @Test
    public void testServiceDispatchesGet() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doGet(ServletRequest req, ServletResponse resp) {
                called.set(true);
            }
        };
        servlet.service(new MockServletRequest("/test", "GET"), new MockServletResponse());
        assertTrue(called.get());
    }

    @Test
    public void testServiceDispatchesPost() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doPost(ServletRequest req, ServletResponse resp) {
                called.set(true);
            }
        };
        servlet.service(new MockServletRequest("/test", "POST"), new MockServletResponse());
        assertTrue(called.get());
    }

    @Test
    public void testServiceDispatchesPut() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doPut(ServletRequest req, ServletResponse resp) {
                called.set(true);
            }
        };
        servlet.service(new MockServletRequest("/test", "PUT"), new MockServletResponse());
        assertTrue(called.get());
    }

    @Test
    public void testServiceDispatchesDelete() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doDelete(ServletRequest req, ServletResponse resp) {
                called.set(true);
            }
        };
        servlet.service(new MockServletRequest("/test", "DELETE"), new MockServletResponse());
        assertTrue(called.get());
    }

    @Test
    public void testServiceDispatchesHead() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doGet(ServletRequest req, ServletResponse resp) {
                called.set(true); // HEAD defaults to doGet
            }
        };
        servlet.service(new MockServletRequest("/test", "HEAD"), new MockServletResponse());
        assertTrue(called.get());
    }

    @Test
    public void testServiceDispatchesOptions() throws IOException {
        HttpServlet servlet = new HttpServlet() {
        };
        MockServletResponse response = new MockServletResponse();
        servlet.service(new MockServletRequest("/test", "OPTIONS"), response);

        assertEquals(200, response.getStatus());
        assertEquals("OPTIONS", response.getHeader("allow"));
    }

    @Test
    public void testServiceDispatchesPatch() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doPatch(ServletRequest req, ServletResponse resp) {
                called.set(true);
            }
        };
        servlet.service(new MockServletRequest("/test", "PATCH"), new MockServletResponse());
        assertTrue(called.get());
    }

    @Test
    public void testUnsupportedMethodDefault() throws IOException {
        HttpServlet servlet = new HttpServlet() {
        };
        MockServletResponse response = new MockServletResponse();
        servlet.service(new MockServletRequest("/test", "GET"), response);

        assertEquals(405, response.getStatus()); // default doGet sends 405
        assertEquals("OPTIONS", response.getHeader("allow"));
    }

    @Test
    public void testUnknownMethod() throws IOException {
        HttpServlet servlet = new HttpServlet() {
        };
        MockServletResponse response = new MockServletResponse();
        servlet.service(new MockServletRequest("/test", "UNKNOWN"), response);
        assertEquals(501, response.getStatus());
    }

    @Test
    public void testMethodNamesAreCaseSensitive() throws IOException {
        AtomicBoolean called = new AtomicBoolean(false);
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doGet(ServletRequest req, ServletResponse resp) {
                called.set(true);
            }
        };

        for (String method : new String[] { "get", "Get", "post", "put", "delete", "head", "options", "patch" }) {
            MockServletResponse response = new MockServletResponse();
            servlet.service(new MockServletRequest("/test", method), response);

            assertEquals(501, response.getStatus(), method);
            assertFalse(called.get());
        }
    }

    @Test
    public void defaultRejectionsAlwaysIncludeTheResourcesAllow() throws IOException {
        HttpServlet servlet = new HttpServlet() {
        };
        for (String method : new String[] { "GET", "HEAD", "POST", "PUT", "DELETE", "PATCH" }) {
            MockServletResponse response = new MockServletResponse();
            servlet.service(new MockServletRequest("/test", method), response);

            assertEquals(405, response.getStatus(), method);
            assertEquals("OPTIONS", response.getHeader("Allow"), method);
        }
    }

    @Test
    public void inheritedHandlersAreAdvertisedWithoutInvokingThem() throws IOException {
        AtomicBoolean called = new AtomicBoolean();
        class ReadServlet extends HttpServlet {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
                called.set(true);
            }
        }
        HttpServlet servlet = new ReadServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                called.set(true);
            }
        };
        assertAllow(servlet, "GET, HEAD, POST, OPTIONS");
        assertFalse(called.get());
    }

    @Test
    public void headOverrideDoesNotInventGetSupport() throws IOException {
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doHead(ServletRequest request, ServletResponse response) {
            }
        };
        assertAllow(servlet, "HEAD, OPTIONS");
        MockServletResponse response = new MockServletResponse();
        servlet.service(new MockServletRequest("/test", "GET"), response);

        assertEquals(405, response.getStatus());
        assertEquals("HEAD, OPTIONS", response.getHeader("Allow"));
    }

    @Test
    public void allowedMethodsDoNotLeakBetweenServletClasses() throws IOException {
        HttpServlet reader = new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
            }
        };
        HttpServlet writer = new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
            }

            @Override
            protected void doPut(ServletRequest request, ServletResponse response) {
            }

            @Override
            protected void doDelete(ServletRequest request, ServletResponse response) {
            }

            @Override
            protected void doPatch(ServletRequest request, ServletResponse response) {
            }
        };

        for (int i = 0; i < 3; i++) {
            assertAllow(reader, "GET, HEAD, OPTIONS");
            assertAllow(writer, "POST, PUT, DELETE, OPTIONS, PATCH");
            assertAllow(new HttpServlet() {
            }, "OPTIONS");
        }
    }

    @Test
    public void similarlyNamedOverloadsAreNotRequestHandlers() throws IOException {
        HttpServlet servlet = new HttpServlet() {
            private void doGet(String request, ServletResponse response) {
            }

            private void doPost(ServletRequest request) {
            }
        };
        assertAllow(servlet, "OPTIONS");
    }

    @Test
    public void explicitResourceAllowIncludingEmptyIsPreserved() throws IOException {
        HttpServlet servlet = new HttpServlet() {
        };
        for (String method : new String[] { "GET", "OPTIONS" }) {
            for (String allow : new String[] { "REPORT", "" }) {
                MockServletResponse response = new MockServletResponse();
                response.setHeader("Allow", allow);
                servlet.service(new MockServletRequest("/test", method), response);

                assertEquals(StringUtils.equals(method, "GET") ? 405 : 200, response.getStatus());
                assertEquals(allow, response.getHeader("Allow"));
            }
        }
    }

    private static void assertAllow(HttpServlet servlet, String expected) throws IOException {
        MockServletResponse response = new MockServletResponse();
        servlet.service(new MockServletRequest("/test", "OPTIONS"), response);

        assertEquals(200, response.getStatus());
        assertEquals(expected, response.getHeader("Allow"));
    }

    @Test
    public void testInitAndDestroy() throws Exception {
        AtomicBoolean initCalled = new AtomicBoolean(false);
        AtomicBoolean destroyCalled = new AtomicBoolean(false);

        HttpServlet servlet = new HttpServlet() {
            @Override
            public void init(ServletContext context) {
                initCalled.set(true);
            }

            @Override
            public void destroy() {
                destroyCalled.set(true);
            }
        };

        servlet.init(null);
        assertTrue(initCalled.get());

        servlet.destroy();
        assertTrue(destroyCalled.get());
    }
}
