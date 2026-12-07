/*
 * Copyright 2015-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole;

/** 在命令解析前验证口令；实现可根据会话信息接入自己的认证系统。 */
@FunctionalInterface
public interface TelAuthenticator {
    boolean authenticate(TelSession session, String password) throws Exception;
}
