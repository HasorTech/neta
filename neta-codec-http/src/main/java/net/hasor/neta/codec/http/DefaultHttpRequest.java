/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
/**
 * Default implementation of {@link HttpRequest}.
 * <p>
 * This object stores request control data. Header blocks and content chunks
 * are represented later in the message stream as separate {@link HttpHeaders} and
 * {@link HttpContent} objects.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class DefaultHttpRequest extends AbstractHttpObject<HttpRequest> implements HttpRequest {
    private HttpVersion  version;
    private HttpMethod   method;
    private String       uri;
    private String       scheme;
    private CharSequence versionText;
    private CharSequence methodText;
    private CharSequence uriText;
    private boolean      methodSensitive;
    private boolean      uriSensitive;
    private boolean      schemeSensitive;

    /** Copies request-line values, sensitivity and message state without retaining the source. */
    public DefaultHttpRequest(HttpRequest source) {
        this(source.protocolVersion(), source.method(), source.uri());
        this.methodSensitive = source.isMethodSensitive();
        this.uriSensitive = source.isUriSensitive();
        this.scheme = source.scheme();
        this.schemeSensitive = source.isSchemeSensitive();
        this.inheritHttpObjectState(source);
    }

    /**
     * Create a request start-line object.
     * @param version HTTP version
     * @param method HTTP method
     * @param uri request target
     */
    public DefaultHttpRequest(HttpVersion version, HttpMethod method, String uri) {
        this(version, method, (CharSequence) uri);
    }

    public DefaultHttpRequest(HttpVersion version, HttpMethod method, CharSequence uri) {
        if (version == null) {
            throw new IllegalArgumentException("version must not be null");
        }
        if (method == null) {
            throw new IllegalArgumentException("method must not be null");
        }
        if (uri == null) {
            throw new IllegalArgumentException("uri must not be null");
        }

        this.version = version;
        this.method = method;
        this.uri = uri instanceof String ? (String) uri : null;
        this.versionText = version.text();
        this.methodText = method.name();
        this.uriText = uri;
    }

    /**
     * Create a request start-line object from parsed text fields.
     * @param version raw protocol version text
     * @param method raw request method text
     * @param uri raw request target text
     */
    public DefaultHttpRequest(String version, String method, String uri) {
        this(version, method, (CharSequence) uri);
    }

    public DefaultHttpRequest(CharSequence version, CharSequence method, CharSequence uri) {
        if (version == null) {
            throw new IllegalArgumentException("version must not be empty");
        }
        if (method == null) {
            throw new IllegalArgumentException("method must not be empty");
        }
        if (uri == null) {
            throw new IllegalArgumentException("uri must not be null");
        }

        this.versionText = version;
        this.methodText = method;
        this.uriText = uri;
    }

    @Override
    protected HttpRequest self() {
        return this;
    }

    /**
     * Return the protocol version.
     */
    @Override
    public HttpVersion protocolVersion() {
        if (this.version == null && this.versionText != null) {
            CharSequence rawVersion = this.versionText;
            this.version = HttpVersion.valueOf(rawVersion);
            this.versionText = this.version.text();
            HttpCharSequences.release(rawVersion);
        }
        return version;
    }

    /**
     * Return the raw protocol version text.
     * @return raw protocol version text
     */
    public String protocolVersionText() {
        if (this.version != null) {
            this.versionText = this.version.text();
            return (String) this.versionText;
        }

        String resolved = HttpCharSequences.materialize(this.versionText);
        this.versionText = resolved;
        return resolved;
    }

    /**
     * Set the protocol version on the request line.
     * @param version protocol version
     * @return current request instance
     */
    @Override
    public HttpRequest protocolVersion(HttpVersion version) {
        if (version == null) {
            throw new IllegalArgumentException("version must not be null");
        }

        HttpCharSequences.release(this.versionText);
        this.version = version;
        this.versionText = version.text();
        return this;
    }

    /**
     * Return the request method.
     */
    @Override
    public HttpMethod method() {
        if (this.method == null && this.methodText != null) {
            CharSequence rawMethod = this.methodText;
            this.method = HttpMethod.valueOf(rawMethod);
            this.methodText = this.method.name();
            HttpCharSequences.release(rawMethod);
        }
        return method;
    }

    /**
     * Return the raw request method text.
     * @return raw request method text
     */
    public String methodText() {
        if (this.method != null) {
            this.methodText = this.method.name();
            return (String) this.methodText;
        }

        String resolved = HttpCharSequences.materialize(this.methodText);
        this.methodText = resolved;
        return resolved;
    }

    /**
     * Set the request method on the request line.
     * @param method request method
     * @return current request instance
     */
    @Override
    public HttpRequest method(HttpMethod method) {
        if (method == null) {
            throw new IllegalArgumentException("method must not be null");
        }

        HttpCharSequences.release(this.methodText);
        this.method = method;
        this.methodText = method.name();
        return this;
    }

    @Override
    public boolean isMethodSensitive() {
        return this.methodSensitive;
    }

    @Override
    public HttpRequest method(HttpMethod method, boolean sensitive) {
        this.method(method);
        this.methodSensitive = sensitive;
        return this;
    }

    /**
     * Return the request target.
     */
    @Override
    public String uri() {
        if (this.uri == null) {
            this.uri = HttpCharSequences.materialize(this.uriText);
            this.uriText = this.uri;
        }
        return uri;
    }

    /**
     * Set the request target on the request line.
     * @param uri request target
     * @return current request instance
     */
    @Override
    public HttpRequest uri(String uri) {
        if (uri == null) {
            throw new IllegalArgumentException("uri must not be null");
        }

        HttpCharSequences.release(this.uriText);
        this.uri = uri;
        this.uriText = uri;
        return this;
    }

    @Override
    public boolean isUriSensitive() {
        return this.uriSensitive;
    }

    @Override
    public HttpRequest uri(String uri, boolean sensitive) {
        this.uri(uri);
        this.uriSensitive = sensitive;
        return this;
    }

    @Override
    public String scheme() {
        return this.scheme;
    }

    @Override
    public HttpRequest scheme(String scheme) {
        this.scheme = scheme;
        return this;
    }

    @Override
    public boolean isSchemeSensitive() {
        return this.schemeSensitive;
    }

    @Override
    public HttpRequest scheme(String scheme, boolean sensitive) {
        this.scheme = scheme;
        this.schemeSensitive = sensitive;
        return this;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "(version: " + protocolVersionText() + ", method: " + methodText() + ", uri: " + uri() + ", bad: " + this.isBad() + ')';
    }

    /**
     * Release the state held by this request object.
     */
    @Override
    public void release() {
        this.resetHttpObjectState();
        HttpCharSequences.release(this.versionText);
        HttpCharSequences.release(this.methodText);
        HttpCharSequences.release(this.uriText);
        this.version = null;
        this.method = null;
        this.uri = null;
        this.scheme = null;
        this.versionText = null;
        this.methodText = null;
        this.uriText = null;
        this.methodSensitive = false;
        this.uriSensitive = false;
        this.schemeSensitive = false;
    }
}
