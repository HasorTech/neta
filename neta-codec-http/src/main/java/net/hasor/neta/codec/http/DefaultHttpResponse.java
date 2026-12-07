/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Default implementation of {@link HttpResponse}.
 * <p>
 * This object stores only the response status line. Header blocks and content chunks
 * are represented later in the message stream as separate {@link HttpHeaders} and
 * {@link HttpContent} objects.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class DefaultHttpResponse extends AbstractHttpObject<HttpResponse> implements HttpResponse {
    private       HttpVersion  version;
    private       HttpStatus   status;
    private       CharSequence reasonText;
    private       CharSequence versionText;
    private       CharSequence statusText;
    private       boolean      statusSensitive;
    private final Boolean      decodedBodyForbidden;

    /** Copies status-line values, sensitivity and message state without retaining the source. */
    public DefaultHttpResponse(HttpResponse source) {
        this(source.protocolVersion().text(), source.statusText(), source.reasonText());
        this.statusSensitive = source.isStatusSensitive();
        this.inheritHttpObjectState(source);
    }

    /**
     * Create a response status-line object.
     * @param version HTTP version
     * @param status HTTP response status
     */
    public DefaultHttpResponse(HttpVersion version, HttpStatus status) {
        this(version, status, null);
    }

    /**
     * Creates a response line with the body rule determined during decoding.
     * @param version HTTP version
     * @param status HTTP response status
     * @param decodedBodyForbidden decoded body rule, or null to infer it from the status
     */
    protected DefaultHttpResponse(HttpVersion version, HttpStatus status, Boolean decodedBodyForbidden) {
        if (version == null) {
            throw new IllegalArgumentException("version must not be null");
        }
        if (status == null) {
            throw new IllegalArgumentException("status must not be null");
        }

        this.version = version;
        this.status = status;
        this.versionText = version.text();
        this.statusText = status.codeAsString();
        this.reasonText = status.reasonPhrase();
        this.decodedBodyForbidden = decodedBodyForbidden;
    }

    /**
     * Create a response status-line object from parsed text fields.
     * @param version raw protocol version text
     * @param status raw status code text
     * @param reason raw reason phrase text
     */
    public DefaultHttpResponse(String version, String status, String reason) {
        this(version, status, (CharSequence) reason);
    }

    /**
     * Create response metadata, taking ownership of releasable text views on success.
     * Version text must be nonempty and status text must be three decimal digits in 100..999.
     * Wire-version, status-range and reason-phrase restrictions belong to the selected codec.
     */
    public DefaultHttpResponse(CharSequence version, CharSequence status, CharSequence reason) {
        if (StringUtils.isEmpty(version)) {
            throw new IllegalArgumentException("version must not be empty");
        }

        HttpStatus.parseCode(status);
        this.versionText = version;
        this.statusText = status;
        this.reasonText = reason == null ? "" : reason;
        this.decodedBodyForbidden = null;
    }

    /**
     * Create a response status object from a complete status line without the trailing CRLF.
     * The readable bytes are copied without retaining the buffer or changing its indices.
     * @param statusLine status line bytes
     */
    public DefaultHttpResponse(ByteBuf statusLine) {
        if (statusLine == null) {
            throw new IllegalArgumentException("statusLine must not be null");
        }
        parseStatusLine(statusLine);
        this.decodedBodyForbidden = null;
    }

    final boolean isBodyForbidden() {
        if (this.decodedBodyForbidden != null) {
            return this.decodedBodyForbidden;
        }

        return this.status().forbidsResponseBody(null);
    }

    /** Whether the decoded framing allows the response to carry content subject to coding. */
    protected boolean permitsContentCoding() {
        return !Boolean.TRUE.equals(this.decodedBodyForbidden);
    }

    private void parseStatusLine(ByteBuf line) {
        int end = line.readableBytes();
        int firstSpace = -1;
        int secondSpace = -1;

        for (int i = 0; i < end; i++) {
            if (line.getByte(i) == ' ') {
                if (firstSpace < 0) {
                    firstSpace = i;
                } else {
                    secondSpace = i;
                    break;
                }
            }
        }
        if (firstSpace <= 0 || secondSpace < 0) {
            throw new IllegalArgumentException("invalid status line separators");
        }

        this.versionText = line.getString(0, firstSpace, StandardCharsets.US_ASCII);
        this.statusText = line.getString(firstSpace + 1, secondSpace - firstSpace - 1, StandardCharsets.US_ASCII);
        HttpStatus.parseCode(this.statusText);
        this.reasonText = line.getString(secondSpace + 1, end - secondSpace - 1, StandardCharsets.ISO_8859_1);
    }

    @Override
    protected HttpResponse self() {
        return this;
    }

    /**
     * Return the protocol version.
     */
    @Override
    public HttpVersion protocolVersion() {
        if (this.version == null) {
            CharSequence rawVersion = this.versionText;
            this.version = HttpVersion.valueOf(rawVersion);
            this.versionText = this.version.text();
            HttpCharSequences.release(rawVersion);
        }
        return version;
    }

    /**
     * Set the protocol version on the status line.
     * @param version protocol version
     * @return current response instance
     */
    @Override
    public HttpResponse protocolVersion(HttpVersion version) {
        if (version == null) {
            throw new IllegalArgumentException("version must not be null");
        }

        HttpCharSequences.release(this.versionText);
        this.version = version;
        this.versionText = version.text();
        return this;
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
     * Return the response status.
     */
    @Override
    public HttpStatus status() {
        if (this.status == null) {
            CharSequence rawStatus = this.statusText;
            CharSequence rawReason = this.reasonText;
            this.status = HttpStatus.valueOf(rawStatus, rawReason);
            this.statusText = this.status.codeAsString();
            this.reasonText = this.status.reasonPhrase();
            HttpCharSequences.release(rawStatus);
            HttpCharSequences.release(rawReason);
        }
        return status;
    }

    /**
     * Set the response status on the status line.
     * @param status response status
     * @return current response instance
     */
    @Override
    public HttpResponse status(HttpStatus status) {
        if (status == null) {
            throw new IllegalArgumentException("status must not be null");
        }

        HttpCharSequences.release(this.statusText);
        HttpCharSequences.release(this.reasonText);
        this.status = status;
        this.statusText = status.codeAsString();
        this.reasonText = status.reasonPhrase();
        return this;
    }

    @Override
    public boolean isStatusSensitive() {
        return this.statusSensitive;
    }

    @Override
    public HttpResponse status(HttpStatus status, boolean sensitive) {
        this.status(status);
        this.statusSensitive = sensitive;
        return this;
    }

    /**
     * Return the status code text.
     */
    @Override
    public String statusText() {
        if (this.status != null) {
            this.statusText = this.status.codeAsString();
            return (String) this.statusText;
        }

        String resolved = HttpCharSequences.materialize(this.statusText);
        this.statusText = resolved;
        return resolved;
    }

    /**
     * Set the reason phrase.
     * @param reason reason phrase, or null for an absent phrase
     * @return current response instance
     */
    @Override
    public HttpResponse reasonText(String reason) {
        HttpCharSequences.release(this.reasonText);
        this.reasonText = StringUtils.defaultString(reason);
        this.status = null;
        return this;
    }

    /**
     * Return the reason phrase.
     */
    @Override
    public String reasonText() {
        if (this.status != null) {
            this.reasonText = this.status.reasonPhrase();
            return (String) this.reasonText;
        }

        String resolved = HttpCharSequences.materialize(this.reasonText);
        this.reasonText = resolved;
        return resolved;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "(streamId=" + this.streamId() + ", version: " + protocolVersionText() + ", status: " + statusText() + ' ' + reasonText() + ')';
    }

    /**
     * Release the state held by this response object.
     */
    @Override
    public void release() {
        this.resetHttpObjectState();
        HttpCharSequences.release(this.versionText);
        HttpCharSequences.release(this.statusText);
        HttpCharSequences.release(this.reasonText);
        this.version = null;
        this.status = null;
        this.versionText = null;
        this.statusText = null;
        this.reasonText = null;
        this.statusSensitive = false;
    }
}
