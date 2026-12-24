/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
module net.hasor.neta.codec.ai {
    requires transitive net.hasor.neta.handler.codec;
    requires static com.google.protobuf;

    exports net.hasor.neta.codec.ai;
    exports net.hasor.neta.codec.ai.a2a;
    exports net.hasor.neta.codec.ai.acp;
    exports net.hasor.neta.codec.ai.acp.communication;
    exports net.hasor.neta.codec.ai.agui;
    exports net.hasor.neta.codec.ai.mcp;
    exports net.hasor.neta.codec.ai.openresponses;
    exports net.hasor.neta.codec.ai.protobuf;
}
