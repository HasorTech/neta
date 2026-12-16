/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.codec.http.routing.H2CUpgradePolicyCheck;

/** HTTP/1 decoding limits, client persistence and server h2c admission. */
public class Http1Settings {
    private boolean               keepAlive            = false;
    private int                   maxInitialLineLength = 8192;
    private int                   maxHeaderSize        = 8192;
    private int                   maxChunkSize         = 8192;
    private boolean               h2c;
    private int                   h2cMaxContentLength  = 1048576;
    private H2CUpgradePolicyCheck h2cUpgradePolicy     = null;

    public Http1Settings() {
    }

    Http1Settings(Http1Settings other) {
        this.keepAlive = other.keepAlive;
        this.maxInitialLineLength = other.maxInitialLineLength;
        this.maxHeaderSize = other.maxHeaderSize;
        this.maxChunkSize = other.maxChunkSize;
        this.h2c = other.h2c;
        this.h2cMaxContentLength = other.h2cMaxContentLength;
        this.h2cUpgradePolicy = other.h2cUpgradePolicy;
    }

    public boolean keepAlive() {
        return this.keepAlive;
    }

    public Http1Settings keepAlive(boolean value) {
        this.keepAlive = value;
        return this;
    }

    public int maxInitialLineLength() {
        return this.maxInitialLineLength;
    }

    public Http1Settings maxInitialLineLength(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("Invalid maxInitialLineLength: " + value);
        }
        this.maxInitialLineLength = value;
        return this;
    }

    public int maxHeaderSize() {
        return this.maxHeaderSize;
    }

    public Http1Settings maxHeaderSize(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("Invalid maxHeaderSize: " + value);
        }
        this.maxHeaderSize = value;
        return this;
    }

    public int maxChunkSize() {
        return this.maxChunkSize;
    }

    public Http1Settings maxChunkSize(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("Invalid maxChunkSize: " + value);
        }
        this.maxChunkSize = value;
        return this;
    }

    public boolean h2c() {
        return this.h2c;
    }

    /** Enable cleartext HTTP/1.1 upgrade to HTTP/2 on this connection. */
    public Http1Settings h2c(boolean enabled) {
        this.h2c = enabled;
        return this;
    }

    public int h2cMaxContentLength() {
        return this.h2cMaxContentLength;
    }

    public Http1Settings h2cMaxContentLength(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("Invalid h2cMaxContentLength: " + value);
        }
        this.h2cMaxContentLength = value;
        return this;
    }

    public H2CUpgradePolicyCheck h2cUpgradePolicy() {
        return this.h2cUpgradePolicy;
    }

    public Http1Settings h2cUpgradePolicy(H2CUpgradePolicyCheck value) {
        this.h2cUpgradePolicy = value;
        return this;
    }
}
