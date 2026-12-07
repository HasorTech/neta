/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.routing;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.HttpStatus;

/** Checks the completed request head before an h2c upgrade. */
@FunctionalInterface
public interface H2CUpgradePolicyCheck {
    /**
     * Decides how the upgrade should proceed before the bridge buffers the remaining request body.
     * @param context protocol context for the upgrade
     * @param request request start line
     * @param headers completed request headers
     * @return null to continue directly, {@link HttpStatus#CONTINUE} to send 100 first, or a final rejection status
     */
    HttpStatus check(ProtoContext context, HttpRequest request, HttpHeaders headers);
}
