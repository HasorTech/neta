/*
 * Copyright 2014 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package net.hasor.neta.codec.http;
/**
 * Standard HTTP header value constants.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public interface HttpHeaderValues {
    /** {@code "application/json"} */
    String APPLICATION_JSON                  = "application/json";
    /** {@code "application/x-www-form-urlencoded"} */
    String APPLICATION_X_WWW_FORM_URLENCODED = "application/x-www-form-urlencoded";
    /** {@code "application/octet-stream"} */
    String APPLICATION_OCTET_STREAM          = "application/octet-stream";
    /** {@code "application/xhtml+xml"} */
    String APPLICATION_XHTML                 = "application/xhtml+xml";
    /** {@code "application/xml"} */
    String APPLICATION_XML                   = "application/xml";
    /** {@code "application/zstd"} */
    String APPLICATION_ZSTD                  = "application/zstd";
    /** {@code "attachment"}, see {@link HttpHeaderNames#CONTENT_DISPOSITION}. */
    String ATTACHMENT                        = "attachment";
    /** {@code "base64"} */
    String BASE64                            = "base64";
    /** {@code "binary"} */
    String BINARY                            = "binary";
    /** {@code "boundary"} */
    String BOUNDARY                          = "boundary";
    /** {@code "bytes"} */
    String BYTES                             = "bytes";
    /** {@code "charset"} */
    String CHARSET                           = "charset";
    /** {@code "chunked"} */
    String CHUNKED                           = "chunked";
    /** {@code "close"} */
    String CLOSE                             = "close";
    /** {@code "compress"} */
    String COMPRESS                          = "compress";
    /** {@code "100-continue"} */
    String CONTINUE                          = "100-continue";
    /** {@code "deflate"} */
    String DEFLATE                           = "deflate";
    /** {@code "x-deflate"} */
    String X_DEFLATE                         = "x-deflate";
    /** {@code "file"}, see {@link HttpHeaderNames#CONTENT_DISPOSITION}. */
    String FILE                              = "file";
    /** {@code "filename"}, see {@link HttpHeaderNames#CONTENT_DISPOSITION}. */
    String FILENAME                          = "filename";
    /** {@code "form-data"}, see {@link HttpHeaderNames#CONTENT_DISPOSITION}. */
    String FORM_DATA                         = "form-data";
    /** {@code "gzip"} */
    String GZIP                              = "gzip";
    /** {@code "br"} */
    String BR                                = "br";
    /** {@code "snappy"} */
    String SNAPPY                            = "snappy";
    /** {@code "zstd"} */
    String ZSTD                              = "zstd";
    /** {@code "gzip,deflate"} */
    String GZIP_DEFLATE                      = "gzip,deflate";
    /** {@code "x-gzip"} */
    String X_GZIP                            = "x-gzip";
    /** {@code "identity"} */
    String IDENTITY                          = "identity";
    /** {@code "keep-alive"} */
    String KEEP_ALIVE                        = "keep-alive";
    /** {@code "max-age"} */
    String MAX_AGE                           = "max-age";
    /** {@code "max-stale"} */
    String MAX_STALE                         = "max-stale";
    /** {@code "min-fresh"} */
    String MIN_FRESH                         = "min-fresh";
    /** {@code "multipart/form-data"} */
    String MULTIPART_FORM_DATA               = "multipart/form-data";
    /** {@code "multipart/mixed"} */
    String MULTIPART_MIXED                   = "multipart/mixed";
    /** {@code "must-revalidate"} */
    String MUST_REVALIDATE                   = "must-revalidate";
    /** {@code "name"}, see {@link HttpHeaderNames#CONTENT_DISPOSITION}. */
    String NAME                              = "name";
    /** {@code "no-cache"} */
    String NO_CACHE                          = "no-cache";
    /** {@code "no-store"} */
    String NO_STORE                          = "no-store";
    /** {@code "no-transform"} */
    String NO_TRANSFORM                      = "no-transform";
    /** {@code "none"} */
    String NONE                              = "none";
    /** {@code "0"} */
    String ZERO                              = "0";
    /** {@code "only-if-cached"} */
    String ONLY_IF_CACHED                    = "only-if-cached";
    /** {@code "private"} */
    String PRIVATE                           = "private";
    /** {@code "proxy-revalidate"} */
    String PROXY_REVALIDATE                  = "proxy-revalidate";
    /** {@code "public"} */
    String PUBLIC                            = "public";
    /** {@code "quoted-printable"} */
    String QUOTED_PRINTABLE                  = "quoted-printable";
    /** {@code "s-maxage"} */
    String S_MAXAGE                          = "s-maxage";
    /** {@code "text/css"} */
    String TEXT_CSS                          = "text/css";
    /** {@code "text/html"} */
    String TEXT_HTML                         = "text/html";
    /** {@code "text/event-stream"} */
    String TEXT_EVENT_STREAM                 = "text/event-stream";
    /** {@code "text/plain"} */
    String TEXT_PLAIN                        = "text/plain";
    /** {@code "trailers"} */
    String TRAILERS                          = "trailers";
    /** {@code "upgrade"} */
    String UPGRADE                           = "upgrade";
    /** {@code "h2c"} */
    String H2C                               = "h2c";
    /** {@code "websocket"} */
    String WEBSOCKET                         = "websocket";
    /** {@code "XmlHttpRequest"} */
    String XML_HTTP_REQUEST                  = "XMLHttpRequest";

}
