/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaderUtils;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.nhttp.server.internal.InternalServletResponse;

/**
 * HTTP Servlet interface, similar to javax.servlet.http.HttpServlet.
 * Implementations handle HTTP requests and produce responses.
 * @author 赵永春 (zyc@hasor.net)
 */
public abstract class HttpServlet {
    private static final ClassValue<SupportedMethods> SUPPORTED_METHODS = new ClassValue<>() {
        @Override
        protected SupportedMethods computeValue(Class<?> type) {
            StringJoiner methods = new StringJoiner(", ");
            boolean get = overrides(type, "doGet");
            if (get) {
                methods.add("GET");
            }
            // The default HEAD handler delegates to GET.
            if (get || overrides(type, "doHead")) {
                methods.add("HEAD");
            }

            if (overrides(type, "doPost")) {
                methods.add("POST");
            }
            boolean put = overrides(type, "doPut");
            if (put) {
                methods.add("PUT");
            }
            if (overrides(type, "doDelete")) {
                methods.add("DELETE");
            }
            methods.add("OPTIONS");
            if (overrides(type, "doPatch")) {
                methods.add("PATCH");
            }
            return new SupportedMethods(methods.toString(), put);
        }
    };

    private record SupportedMethods(String allow, boolean put) {

        @Override
            public boolean equals(Object obj) {
                return obj instanceof SupportedMethods other && Objects.equals(this.allow, other.allow) && this.put == other.put;
            }

            @Override
            public int hashCode() {
                int hash = Objects.hashCode(this.allow);
                hash = 31 * hash + Boolean.hashCode(this.put);
                return hash;
            }

            @Override
            public String toString() {
                return "SupportedMethods[allow=" + this.allow + ", put=" + this.put + "]";
            }
        }

    private static boolean overrides(Class<?> type, String method) {
        for (Class<?> current = type; current != HttpServlet.class; current = current.getSuperclass()) {
            try {
                current.getDeclaredMethod(method, ServletRequest.class, ServletResponse.class);
                return true;
            } catch (NoSuchMethodException ignored) {
            }
        }
        return false;
    }

    private void setDefaultAllow(ServletResponse response) {
        // A resource or filter may supply a dynamic set, including an empty one.
        if (!response.containsHeader("Allow")) {
            response.setHeader("Allow", SUPPORTED_METHODS.get(this.getClass()).allow);
        }
    }

    private void methodNotAllowed(ServletRequest request, ServletResponse response) throws IOException {
        setDefaultAllow(response);
        response.sendError(405, request.getMethod() + " not supported");
    }

    /** Called when the servlet is initialized. Override to perform one-time setup. */
    public void init(ServletContext context) throws Exception {
    }

    /** Called when the servlet is being removed. Override to perform cleanup. */
    public void destroy() {
    }

    /**
     * Dispatches case-sensitive method names to the appropriate doXxx method.
     * Unknown methods receive 501; unimplemented resource handlers receive 405 with Allow.
     */
    public void service(ServletRequest request, ServletResponse response) throws IOException {
        String method = request.getMethod();
        if (StringUtils.equals("GET", method)) {
            doGet(request, response);
        } else if (StringUtils.equals("POST", method)) {
            doPost(request, response);
        } else if (StringUtils.equals("PUT", method)) {
            if (request.getHeader(HttpHeaderNames.CONTENT_RANGE) != null && SUPPORTED_METHODS.get(this.getClass()).put && !supportsPartialPut(request)) {
                response.sendError(400, "Partial PUT is not supported for this resource");
                return;
            }
            doPut(request, response);
        } else if (StringUtils.equals("DELETE", method)) {
            doDelete(request, response);
        } else if (StringUtils.equals("HEAD", method)) {
            doHead(request, response);
        } else if (StringUtils.equals("OPTIONS", method)) {
            doOptions(request, response);
        } else if (StringUtils.equals("PATCH", method)) {
            doPatch(request, response);
        } else {
            response.sendError(501, "Method Not Implemented: " + method);
        }
    }

    /**
     * Evaluates the origin resource's entity-tag and date preconditions in RFC 9110 order.
     * Call after normal request checks and before acting on the selected representation.
     * The caller owns the representation and any metadata needed in a 304 response.
     * When this returns false, the response status is 304 or 412 and the requested action
     * should not be performed. Range and If-Range are evaluated after this check succeeds.
     *
     * @param request the incoming request
     * @param response the uncommitted response
     * @param exists whether the selected representation currently exists
     * @param entityTag its entity tag, or null if unavailable
     * @param lastModified its HTTP modification date, or null if unavailable
     */
    protected final boolean checkPreconditions(ServletRequest request, ServletResponse response, boolean exists, String entityTag, HttpDate lastModified) {
        String method = request.getMethod();
        if (StringUtils.equals("CONNECT", method) || StringUtils.equals("OPTIONS", method) || StringUtils.equals("TRACE", method)) {
            return true;
        }

        List<String> match = request.getHeaders(HttpHeaderNames.IF_MATCH);
        if (!match.isEmpty()) {
            if (!HttpHeaderUtils.matchesEntityTagCondition(match, exists, entityTag, true)) {
                response.setStatus(HttpStatus.PRECONDITION_FAILED.code());
                return false;
            }
        } else if (exists && lastModified != null) {
            HttpDate condition = readConditionDate(request.getHeaders(HttpHeaderNames.IF_UNMODIFIED_SINCE));
            if (condition != null && lastModified.isAfter(condition)) {
                response.setStatus(HttpStatus.PRECONDITION_FAILED.code());
                return false;
            }
        }

        boolean retrieval = StringUtils.equals("GET", method) || StringUtils.equals("HEAD", method);
        List<String> noneMatch = request.getHeaders(HttpHeaderNames.IF_NONE_MATCH);
        if (!noneMatch.isEmpty()) {
            if (HttpHeaderUtils.matchesEntityTagCondition(noneMatch, exists, entityTag, false)) {
                response.setStatus(retrieval ? HttpStatus.NOT_MODIFIED.code() : HttpStatus.PRECONDITION_FAILED.code());
                return false;
            }
        } else if (retrieval && exists && lastModified != null) {
            HttpDate condition = readConditionDate(request.getHeaders(HttpHeaderNames.IF_MODIFIED_SINCE));
            if (condition != null && !lastModified.isAfter(condition)) {
                response.setStatus(HttpStatus.NOT_MODIFIED.code());
                return false;
            }
        }

        return true;
    }

    private static HttpDate readConditionDate(List<String> fields) {
        return fields.size() == 1 ? HttpDate.parse(fields.get(0)) : null;
    }

    protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
        methodNotAllowed(request, response);
    }

    protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
        methodNotAllowed(request, response);
    }

    /**
     * Returns whether the selected resource accepts partial PUT for this request.
     * The default is false. An opted-in {@link #doPut} implementation interprets
     * Content-Range and applies the partial update.
     */
    protected boolean supportsPartialPut(ServletRequest request) {
        return false;
    }

    protected void doPut(ServletRequest request, ServletResponse response) throws IOException {
        methodNotAllowed(request, response);
    }

    protected void doDelete(ServletRequest request, ServletResponse response) throws IOException {
        methodNotAllowed(request, response);
    }

    protected void doHead(ServletRequest request, ServletResponse response) throws IOException {
        doGet(request, response);
        if (response instanceof InternalServletResponse internal && !request.isAsyncStarted()) {
            internal.setHeadRepresentationRendered(true);
        }
    }

    /**
     * Advertises overridden handlers, including inherited handlers and HEAD implied by GET.
     * Resources with dynamic method permissions can set Allow or override this method.
     */
    protected void doOptions(ServletRequest request, ServletResponse response) throws IOException {
        setDefaultAllow(response);
        response.setStatus(200);
    }

    protected void doPatch(ServletRequest request, ServletResponse response) throws IOException {
        methodNotAllowed(request, response);
    }
}
