/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.tconsole;
import java.util.concurrent.ThreadFactory;

/**
 * 命令生命周期定义
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2019年10月30日
 */
public class TelConfig {
    private TelAuthenticator authenticator;
    private int              maxAuthenticationFailures = 3;
    private ThreadFactory    threadFactory;
    private int              workSize                  = 2;
    private boolean          silent                    = false;

    private int  maxSessions       = Integer.MAX_VALUE;
    private int  maxPendingBytes   = Integer.MAX_VALUE;
    private long idleTimeoutMillis = 0;

    public TelAuthenticator getAuthenticator() {
        return this.authenticator;
    }

    public void setAuthenticator(TelAuthenticator authenticator) {
        this.authenticator = authenticator;
    }

    public int getMaxAuthenticationFailures() {
        return this.maxAuthenticationFailures;
    }

    /** 允许的口令错误次数；-1 表示不限制。 */
    public void setMaxAuthenticationFailures(int value) {
        if (value != -1 && value < 1) {
            throw new IllegalArgumentException("maxAuthenticationFailures must be positive or -1");
        }
        this.maxAuthenticationFailures = value;
    }

    public int getMaxSessions() {
        return this.maxSessions;
    }

    public void setMaxSessions(int value) {
        if (value < 1) {
            throw new IllegalArgumentException("maxSessions must be positive");
        }
        this.maxSessions = value;
    }

    public int getMaxPendingBytes() {
        return this.maxPendingBytes;
    }

    public void setMaxPendingBytes(int value) {
        if (value < 1) {
            throw new IllegalArgumentException("maxPendingBytes must be positive");
        }
        this.maxPendingBytes = value;
    }

    public long getIdleTimeoutMillis() {
        return this.idleTimeoutMillis;
    }

    public void setIdleTimeoutMillis(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("idleTimeoutMillis must be nonnegative");
        }
        this.idleTimeoutMillis = value;
    }

    public ThreadFactory getThreadFactory() {
        return this.threadFactory;
    }

    public void setThreadFactory(ThreadFactory threadFactory) {
        this.threadFactory = threadFactory;
    }

    public int getWorkSize() {
        return this.workSize;
    }

    public void setWorkSize(int workSize) {
        this.workSize = workSize;
    }

    public boolean isSilent() {
        return this.silent;
    }

    public void setSilent(boolean silent) {
        this.silent = silent;
    }
}