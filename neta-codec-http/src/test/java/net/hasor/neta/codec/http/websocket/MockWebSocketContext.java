/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.Collections;
import java.util.List;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;

final class MockWebSocketContext implements WebSocketContext {
    private final boolean server;
    private final int version;
    private final String requestPath;

    MockWebSocketContext(boolean server, int version, String requestPath) {
        this.server = server;
        this.version = version;
        this.requestPath = requestPath;
    }

    private MockWebSocketContext(boolean server, WebSocketVersion version, String requestPath) {
        this(server, version.code(), requestPath);
    }

    static MockWebSocketContext server(WebSocketVersion version, String requestPath) {
        return new MockWebSocketContext(true, version, requestPath);
    }

    static MockWebSocketContext client(WebSocketVersion version, String requestPath) {
        return new MockWebSocketContext(false, version, requestPath);
    }

    @Override
    public boolean isReady() {
        return true;
    }

    @Override
    public boolean isClient() {
        return !this.server;
    }

    @Override
    public String subProtocol() {
        return null;
    }

    @Override
    public HttpMethod requestMethod() {
        return null;
    }

    @Override
    public HttpVersion requestProtocolVersion() {
        return null;
    }

    @Override
    public String requestScheme() {
        return null;
    }

    @Override
    public String requestHost() {
        return null;
    }

    @Override
    public String requestOrigin() {
        return null;
    }

    @Override
    public String extensions() {
        return null;
    }

    @Override
    public List<WebSocketExtensionResult> extensionList() {
        return Collections.emptyList();
    }

    @Override
    public boolean hasExtension(String name) {
        return false;
    }

    @Override
    public boolean server() {
        return this.server;
    }

    @Override
    public int version() {
        return this.version;
    }

    @Override
    public String requestPath() {
        return this.requestPath;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof MockWebSocketContext other
            && this.server == other.server
            && this.version == other.version
            && java.util.Objects.equals(this.requestPath, other.requestPath);
    }

    @Override
    public int hashCode() {
        int hash = Boolean.hashCode(this.server);
        hash = 31 * hash + Integer.hashCode(this.version);
        hash = 31 * hash + java.util.Objects.hashCode(this.requestPath);
        return hash;
    }

    @Override
    public String toString() {
        return "MockWebSocketContext[server=" + this.server + ", version=" + this.version + ", requestPath=" + this.requestPath + "]";
    }
}
