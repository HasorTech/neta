/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.launcher;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.tconsole.client.TelClient;
import net.hasor.tconsole.launcher.telnet.SocketTelService;
import net.hasor.test.tconsole.TestExecutor;
import org.junit.jupiter.api.Test;

public class NetaServerTest {
    @Test
    public void server_test_1() throws Exception {
        try (SocketTelService server = new SocketTelService(); TelClient client = new TelClient()) {
            server.addCommand("test", new TestExecutor());
            server.start(0);
            int port = ((InetSocketAddress) server.getListenAddress()).getPort();

            client.connectTo(new InetSocketAddress("127.0.0.1", port));
            assert ((InetSocketAddress) client.remoteAddress()).getPort() == port;

            String help = client.sendCommand("help");
            assert help.contains(" - exit  out of console.");
            assert help.contains(" - set   set/get environment variables of console.");
            assert help.contains(" - test  hello help.");

            String exit = client.sendCommand("exit");
            assert StringUtils.equals(exit, "");
            assert !client.isConnected();
        }
    }
}
