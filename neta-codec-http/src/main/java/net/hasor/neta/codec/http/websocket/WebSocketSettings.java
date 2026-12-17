/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.headers.HttpFieldSyntax;
import net.hasor.neta.codec.http.websocket.extensions.DeflateFrameSupport;
import net.hasor.neta.codec.http.websocket.extensions.PerMessageDeflateSupport;
import net.hasor.neta.codec.http.websocket.extensions.XWebkitDeflateFrameSupport;

/**
 * Unified entry point for WebSocket settings.
 * <p>
 * This type centralizes configuration related to the WebSocket handshake,
 * extensions, and subsequent frame-layer and runtime behavior.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-07
 */
public class WebSocketSettings {
    static final         WebSocketHandshakeAuthorizer DEFAULT_HANDSHAKE_AUTHORIZER = (context, event, c) -> c.accept();
    private static final WebSocketSettings            DEFAULT_V0                   = new WebSocketSettings(WebSocketVersion.V0);
    private static final WebSocketSettings            DEFAULT_V7                   = new WebSocketSettings(WebSocketVersion.V7);
    private static final WebSocketSettings            DEFAULT_V8                   = new WebSocketSettings(WebSocketVersion.V8);
    private static final WebSocketSettings            DEFAULT_V13                  = new WebSocketSettings(WebSocketVersion.V13);
    private              boolean                      messageMode                  = false;
    private              boolean                      aggregateFragments           = false;
    private              int                          maxPayloadChunkLength        = Integer.MAX_VALUE;
    private              int                          maxMessagePayloadLength      = Integer.MAX_VALUE;
    private              int                          maxFramePayloadLength        = 0;
    private              List<String>                 subProtocols                 = List.of();
    private              boolean                      subProtocolRequired;
    private final        WebSocketVersion             version;
    private              WebSocketAutoHandshakeConfig handshakeAutoConfig;
    private              WebSocketHandshakeAuthorizer handshakeAuthorizer;
    private final        List<WebSocketExtension>     extensionSupports;

    /**
     * Create a settings object with default values.
     * @param version WebSocket version
     * @return settings object
     */
    public static WebSocketSettings of(WebSocketVersion version) {
        return new WebSocketSettings(version);
    }

    /**
     * Create a settings object.
     * @param version WebSocket version
     */
    public WebSocketSettings(WebSocketVersion version) {
        this.version = Objects.requireNonNull(version, "version is null");
        this.handshakeAuthorizer = DEFAULT_HANDSHAKE_AUTHORIZER;
        this.extensionSupports = new ArrayList<>(1);
    }

    public WebSocketSettings(WebSocketSettings other) {
        this(other.version);
        this.handshakeAutoConfig = other.handshakeAutoConfig;
        this.handshakeAuthorizer = other.handshakeAuthorizer;
        this.extensionSupports.addAll(other.extensionSupports);
        this.subProtocols = other.subProtocols;
        this.subProtocolRequired = other.subProtocolRequired;
        this.messageMode = other.messageMode;
        this.aggregateFragments = other.aggregateFragments;
        this.maxPayloadChunkLength = other.maxPayloadChunkLength;
        this.maxMessagePayloadLength = other.maxMessagePayloadLength;
        this.maxFramePayloadLength = other.maxFramePayloadLength;
    }

    /** Client offers and server preference order. Sub-protocol names are case sensitive. */
    public WebSocketSettings subProtocols(String... protocols) {
        List<String> names = new ArrayList<>(protocols.length);
        for (String name : protocols) {
            if (StringUtils.isEmpty(name) || !name.chars().allMatch(HttpFieldSyntax::isTokenCharacter) || names.contains(name)) {
                throw new IllegalArgumentException("Invalid or duplicate WebSocket sub-protocol: " + name);
            }
            names.add(name);
        }
        this.subProtocols = List.copyOf(names);
        return this;
    }

    public List<String> subProtocols() {
        return this.subProtocols;
    }

    /** Fail the handshake if neither endpoint can agree on a sub-protocol. */
    public WebSocketSettings subProtocolRequired(boolean required) {
        this.subProtocolRequired = required;
        return this;
    }

    public boolean subProtocolRequired() {
        return this.subProtocolRequired;
    }

    public boolean messageMode() {
        return this.messageMode;
    }

    public WebSocketSettings messageMode(boolean value) {
        this.messageMode = value;
        return this;
    }

    public boolean aggregateFragments() {
        return this.aggregateFragments;
    }

    public WebSocketSettings aggregateFragments(boolean value) {
        this.aggregateFragments = value;
        return this;
    }

    public int maxPayloadChunkLength() {
        return this.maxPayloadChunkLength;
    }

    public WebSocketSettings maxPayloadChunkLength(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("Invalid maxPayloadChunkLength: " + value);
        }
        this.maxPayloadChunkLength = value;
        return this;
    }

    public int maxMessagePayloadLength() {
        return this.maxMessagePayloadLength;
    }

    public WebSocketSettings maxMessagePayloadLength(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("Invalid maxMessagePayloadLength: " + value);
        }
        this.maxMessagePayloadLength = value;
        return this;
    }

    public int maxFramePayloadLength() {
        return this.maxFramePayloadLength;
    }

    public WebSocketSettings maxFramePayloadLength(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("Invalid maxFramePayloadLength: " + value);
        }
        this.maxFramePayloadLength = value;
        return this;
    }

    /**
     * Return the WebSocket version.
     */
    public WebSocketVersion version() {
        return this.version;
    }

    /**
     * Return the automatic handshake configuration.
     */
    public WebSocketAutoHandshakeConfig autoHandshakeConfig() {
        return this.handshakeAutoConfig;
    }

    /**
     * Return the handshake authorizer.
     */
    public WebSocketHandshakeAuthorizer handshakeAuthorizer() {
        return this.handshakeAuthorizer;
    }

    /**
     * Return the list of registered extension support implementations.
     */
    public List<WebSocketExtension> extensionSupports() {
        return Collections.unmodifiableList(this.extensionSupports);
    }

    /**
     * Set the automatic handshake configuration.
     * @param autoHandshakeConfig automatic handshake configuration
     * @return current settings object
     */
    public WebSocketSettings autoHandshakeConfig(WebSocketAutoHandshakeConfig autoHandshakeConfig) {
        this.handshakeAutoConfig = autoHandshakeConfig;
        return this;
    }

    /**
     * Set the handshake authorizer.
     * @param handshakeAuthorizer handshake authorizer
     * @return current settings object
     */
    public WebSocketSettings handshakeAuthorizer(WebSocketHandshakeAuthorizer handshakeAuthorizer) {
        this.handshakeAuthorizer = handshakeAuthorizer != null ? handshakeAuthorizer : DEFAULT_HANDSHAKE_AUTHORIZER;
        return this;
    }

    public boolean hasHandshakeAuthorizer() {
        return this.handshakeAuthorizer != DEFAULT_HANDSHAKE_AUTHORIZER;
    }

    static WebSocketSettings defaultSettings(WebSocketVersion version) {
        Objects.requireNonNull(version, "version is null");
        switch (version) {
            case V0:
                return DEFAULT_V0;
            case V7:
                return DEFAULT_V7;
            case V8:
                return DEFAULT_V8;
            case V13:
                return DEFAULT_V13;
            default:
                throw new IllegalArgumentException("unsupported websocket version: " + version);
        }
    }

    /**
     * Register an extension support implementation.
     * @param extensionSupport extension support implementation
     * @return current settings object
     */
    public WebSocketSettings extensionSupport(WebSocketExtension extensionSupport) {
        this.registerExtensionSupport(extensionSupport);
        return this;
    }

    /**
     * Register an extension support implementation.
     * @param extensionSupport extension support implementation
     * @return current settings object
     */
    public WebSocketSettings addExtensionSupport(WebSocketExtension extensionSupport) {
        return this.extensionSupport(extensionSupport);
    }

    /**
     * Enable the built-in default permessage-deflate capability.
     * @return current settings object
     */
    public WebSocketSettings usePerMessageDeflateDefaults() {
        return this.addExtensionSupport(PerMessageDeflateSupport.instance());
    }

    /**
     * Enable the built-in default deflate-frame capability.
     * @return current settings object
     */
    public WebSocketSettings useDeflateFrameDefaults() {
        return this.addExtensionSupport(DeflateFrameSupport.instance());
    }

    /**
     * Enable the built-in default x-webkit-deflate-frame capability.
     * @return current settings object
     */
    public WebSocketSettings useXWebkitDeflateFrameDefaults() {
        return this.addExtensionSupport(XWebkitDeflateFrameSupport.instance());
    }

    private void registerExtensionSupport(WebSocketExtension extensionSupport) {
        if (extensionSupport == null) {
            return;
        }

        if (StringUtils.isBlank(extensionSupport.extensionName())) {
            throw new IllegalArgumentException("extensionSupport.extensionName() is blank");
        }

        for (WebSocketExtension registered : this.extensionSupports) {
            if (registered == extensionSupport) {
                return;
            }
            if (registered != null && StringUtils.equalsIgnoreCase(registered.extensionName(), extensionSupport.extensionName())) {
                throw new IllegalArgumentException("duplicated websocket extension support: " + extensionSupport.extensionName());
            }
        }

        this.extensionSupports.add(extensionSupport);
    }
}
