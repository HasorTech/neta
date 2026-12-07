/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
/**
 * Represents a fully aggregated HTTP response.
 * <p>
 * A {@link FullHttpResponse} collapses the staged response flow into a single object
 * that exposes the status line, the header view, and the aggregated content.
 * It is typically produced by {@link HttpResponseAggregator} or
 * {@link HttpClientDuplexAggregator}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-03
 */
public interface FullHttpResponse extends HttpResponse, LastHttpHeaders, LastHttpContent {
    /** Returns whether the independent trailer section contains any fields. */
    boolean hasTrailingHeaders();

    /**
     * Returns the mutable trailer section, creating it on first access.
     * The response owns this section and releases it with the rest of the message.
     * Trailer fields are not included in the initial-header accessors.
     */
    TrailerHttpHeaders trailingHeaders();
}
