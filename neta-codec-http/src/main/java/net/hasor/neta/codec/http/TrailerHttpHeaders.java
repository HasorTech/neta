/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
/**
 * Represents the field section following HTTP/1.1 chunked content or HTTP/2 content.
 * <p>
 * Trailer headers are independent from the initial header section. They appear
 * after the content, separately from the initial {@link HttpHeaders}.
 * Senders must only add fields whose definitions permit use in trailers (RFC 9110 section 6.5.1).
 * Encoders reject known header-only fields; eligibility of extension fields, and any restrictions
 * imposed by an authentication scheme, remain the sender's responsibility. Receiving a trailer
 * does not authorize merging it into the initial headers.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-10
 */
public interface TrailerHttpHeaders extends HttpHeaders {
}
