/*
 * Copyright 2014 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package net.hasor.neta.codec.http;
/**
 * Standard HTTP header name constants.
 * <p>
 * All names are defined in lowercase so they satisfy HTTP/2 requirements without
 * violating HTTP/1.x constraints. New header names should also always use lowercase.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public interface HttpHeaderNames {
    // ------------------------------------------------------------------------
    // HTTP/1.x baseline headers
    // ------------------------------------------------------------------------
    /** {@code "accept"} */
    String ACCEPT                    = "accept";
    /** {@code "accept-charset"} */
    String ACCEPT_CHARSET            = "accept-charset";
    /** {@code "accept-encoding"} */
    String ACCEPT_ENCODING           = "accept-encoding";
    /** {@code "accept-language"} */
    String ACCEPT_LANGUAGE           = "accept-language";
    /** {@code "age"} */
    String AGE                       = "age";
    /** {@code "allow"} */
    String ALLOW                     = "allow";
    /** {@code "authorization"} */
    String AUTHORIZATION             = "authorization";
    /** {@code "cache-control"} */
    String CACHE_CONTROL             = "cache-control";
    /** {@code "connection"} */
    String CONNECTION                = "connection";
    /** {@code "content-base"} */
    String CONTENT_BASE              = "content-base";
    /** {@code "content-encoding"} */
    String CONTENT_ENCODING          = "content-encoding";
    /** {@code "content-language"} */
    String CONTENT_LANGUAGE          = "content-language";
    /** {@code "content-length"} */
    String CONTENT_LENGTH            = "content-length";
    /** {@code "content-location"} */
    String CONTENT_LOCATION          = "content-location";
    /** {@code "content-transfer-encoding"} */
    String CONTENT_TRANSFER_ENCODING = "content-transfer-encoding";
    /** {@code "content-disposition"} */
    String CONTENT_DISPOSITION       = "content-disposition";
    /** {@code "content-md5"} */
    String CONTENT_MD5               = "content-md5";
    /** {@code "content-range"} */
    String CONTENT_RANGE             = "content-range";
    /** {@code "content-type"} */
    String CONTENT_TYPE              = "content-type";
    /** {@code "cookie"} */
    String COOKIE                    = "cookie";
    /** {@code "date"} */
    String DATE                      = "date";
    /** {@code "etag"} */
    String ETAG                      = "etag";
    /** {@code "expect"} */
    String EXPECT                    = "expect";
    /** {@code "expires"} */
    String EXPIRES                   = "expires";
    /** {@code "from"} */
    String FROM                      = "from";
    /** {@code "host"} */
    String HOST                      = "host";
    /** {@code "if-match"} */
    String IF_MATCH                  = "if-match";
    /** {@code "if-modified-since"} */
    String IF_MODIFIED_SINCE         = "if-modified-since";
    /** {@code "if-none-match"} */
    String IF_NONE_MATCH             = "if-none-match";
    /** {@code "if-range"} */
    String IF_RANGE                  = "if-range";
    /** {@code "if-unmodified-since"} */
    String IF_UNMODIFIED_SINCE       = "if-unmodified-since";
    /** @deprecated Use the {@code "keep-alive"} value with {@link #CONNECTION}. */
    @Deprecated
    String KEEP_ALIVE = "keep-alive";
    /** {@code "last-modified"} */
    String LAST_MODIFIED       = "last-modified";
    /** {@code "location"} */
    String LOCATION            = "location";
    /** {@code "max-forwards"} */
    String MAX_FORWARDS        = "max-forwards";
    /** {@code "pragma"} */
    String PRAGMA              = "pragma";
    /** {@code "proxy-authenticate"} */
    String PROXY_AUTHENTICATE  = "proxy-authenticate";
    /** {@code "proxy-authorization"} */
    String PROXY_AUTHORIZATION = "proxy-authorization";
    /** @deprecated Use the {@code "proxy-connection"} value with {@link #CONNECTION}. */
    @Deprecated
    String PROXY_CONNECTION = "proxy-connection";
    /** {@code "range"} */
    String RANGE             = "range";
    /** {@code "referer"} */
    String REFERER           = "referer";
    /** {@code "retry-after"} */
    String RETRY_AFTER       = "retry-after";
    /** {@code "server"} */
    String SERVER            = "server";
    /** {@code "set-cookie"} */
    String SET_COOKIE        = "set-cookie";
    /** {@code "set-cookie2"} */
    String SET_COOKIE2       = "set-cookie2";
    /** {@code "te"} */
    String TE                = "te";
    /** {@code "trailer"} */
    String TRAILER           = "trailer";
    /** {@code "transfer-encoding"} */
    String TRANSFER_ENCODING = "transfer-encoding";
    /** {@code "upgrade"} */
    String UPGRADE           = "upgrade";
    /** {@code "user-agent"} */
    String USER_AGENT        = "user-agent";
    /** {@code "vary"} */
    String VARY              = "vary";
    /** {@code "via"} */
    String VIA               = "via";
    /** {@code "warning"} */
    String WARNING           = "warning";
    /** {@code "www-authenticate"} */
    String WWW_AUTHENTICATE  = "www-authenticate";

    // ------------------------------------------------------------------------
    // HTTP/1.1 and later extension headers
    // ------------------------------------------------------------------------
    /** {@code "accept-patch"} */
    String ACCEPT_PATCH                           = "accept-patch";
    /** {@code "accept-ranges"} */
    String ACCEPT_RANGES                          = "accept-ranges";
    /** {@code "access-control-allow-credentials"} */
    String ACCESS_CONTROL_ALLOW_CREDENTIALS       = "access-control-allow-credentials";
    /** {@code "access-control-allow-headers"} */
    String ACCESS_CONTROL_ALLOW_HEADERS           = "access-control-allow-headers";
    /** {@code "access-control-allow-methods"} */
    String ACCESS_CONTROL_ALLOW_METHODS           = "access-control-allow-methods";
    /** {@code "access-control-allow-origin"} */
    String ACCESS_CONTROL_ALLOW_ORIGIN            = "access-control-allow-origin";
    /** {@code "access-control-allow-origin"} */
    String ACCESS_CONTROL_ALLOW_PRIVATE_NETWORK   = "access-control-allow-private-network";
    /** {@code "access-control-expose-headers"} */
    String ACCESS_CONTROL_EXPOSE_HEADERS          = "access-control-expose-headers";
    /** {@code "access-control-max-age"} */
    String ACCESS_CONTROL_MAX_AGE                 = "access-control-max-age";
    /** {@code "access-control-request-headers"} */
    String ACCESS_CONTROL_REQUEST_HEADERS         = "access-control-request-headers";
    /** {@code "access-control-request-method"} */
    String ACCESS_CONTROL_REQUEST_METHOD          = "access-control-request-method";
    /** {@code "access-control-request-private-network"} */
    String ACCESS_CONTROL_REQUEST_PRIVATE_NETWORK = "access-control-request-private-network";
    /** {@code "alt-svc"} */
    String ALT_SVC                                = "alt-svc";
    /** {@code "content-security-policy"} */
    String CONTENT_SECURITY_POLICY                = "content-security-policy";
    /** {@code "dnt"} */
    String DNT                                    = "dnt";
    /** {@code "link"} */
    String LINK                                   = "link";
    /** {@code "origin"} */
    String ORIGIN                                 = "origin";
    /** {@code "refresh"} */
    String REFRESH                                = "refresh";
    /** {@code "strict-transport-security"} */
    String STRICT_TRANSPORT_SECURITY              = "strict-transport-security";
    /** {@code "upgrade-insecure-requests"} */
    String UPGRADE_INSECURE_REQUESTS              = "upgrade-insecure-requests";
    /** {@code "x-forwarded-for"} */
    String X_FORWARDED_FOR                        = "x-forwarded-for";
    /** {@code "x-forwarded-proto"}, a proxy field that is independent of the request's target URI scheme. */
    String X_FORWARDED_PROTO                      = "x-forwarded-proto";
    /** {@code "x-frame-options"} */
    String X_FRAME_OPTIONS                        = "x-frame-options";
    /** {@code "x-requested-with"} */
    String X_REQUESTED_WITH                       = "x-requested-with";

    // ------------------------------------------------------------------------
    // WebSocket handshake headers over HTTP/1.1
    // ------------------------------------------------------------------------
    /** {@code "sec-websocket-accept"} */
    String SEC_WEBSOCKET_ACCEPT     = "sec-websocket-accept";
    /** {@code "sec-websocket-protocol"} */
    String SEC_WEBSOCKET_EXTENSIONS = "sec-websocket-extensions";
    /** {@code "sec-websocket-key"} */
    String SEC_WEBSOCKET_KEY        = "sec-websocket-key";
    /** {@code "sec-websocket-key1"} */
    String SEC_WEBSOCKET_KEY1       = "sec-websocket-key1";
    /** {@code "sec-websocket-key2"} */
    String SEC_WEBSOCKET_KEY2       = "sec-websocket-key2";
    /** {@code "sec-websocket-location"} */
    String SEC_WEBSOCKET_LOCATION   = "sec-websocket-location";
    /** {@code "sec-websocket-origin"} */
    String SEC_WEBSOCKET_ORIGIN     = "sec-websocket-origin";
    /** {@code "sec-websocket-protocol"} */
    String SEC_WEBSOCKET_PROTOCOL   = "sec-websocket-protocol";
    /** {@code "sec-websocket-version"} */
    String SEC_WEBSOCKET_VERSION    = "sec-websocket-version";
    /** {@code "websocket-location"} */
    String WEBSOCKET_LOCATION       = "websocket-location";
    /** {@code "websocket-origin"} */
    String WEBSOCKET_ORIGIN         = "websocket-origin";
    /** {@code "websocket-protocol"} */
    String WEBSOCKET_PROTOCOL       = "websocket-protocol";

    // ------------------------------------------------------------------------
    // HTTP/2 and newer headers
    // ------------------------------------------------------------------------
    /** {@code "http2-settings"} */
    String HTTP2_SETTINGS   = "http2-settings";
    /** {@code ":authority"} */
    String PSEUDO_AUTHORITY = ":authority";
    /** {@code ":method"} */
    String PSEUDO_METHOD    = ":method";
    /** {@code ":path"} */
    String PSEUDO_PATH      = ":path";
    /** {@code ":protocol"} */
    String PSEUDO_PROTOCOL  = ":protocol";
    /** {@code ":scheme"} */
    String PSEUDO_SCHEME    = ":scheme";
    /** {@code ":status"} */
    String PSEUDO_STATUS    = ":status";
}
