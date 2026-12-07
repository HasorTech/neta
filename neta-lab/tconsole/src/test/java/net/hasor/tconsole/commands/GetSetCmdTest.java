/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.commands;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.tconsole.client.TelClient;
import net.hasor.tconsole.launcher.telnet.SocketTelService;
import net.hasor.test.tconsole.TestExecutor;
import org.junit.jupiter.api.Test;

public class GetSetCmdTest {
    @Test
    public void getsetTest_1() throws Exception {
        try (SocketTelService server = new SocketTelService(); TelClient client = new TelClient()) {
            server.addCommand("test", new TestExecutor());

            server.start(0);
            int port = ((InetSocketAddress) server.getListenAddress()).getPort();
            client.connectTo(new InetSocketAddress("127.0.0.1", port));

            String vat_a = client.sendCommand("get a");
            assert StringUtils.equals(vat_a, "");
            client.sendCommand("set a=asd");

            vat_a = client.sendCommand("get a");
            assert StringUtils.equals(vat_a, "asd");
        }
    }

    @Test
    public void getsetTest_2() throws Exception {
        try (SocketTelService server = new SocketTelService(); TelClient client = new TelClient()) {
            server.addCommand("test", new TestExecutor());

            server.start(0);
            int port = ((InetSocketAddress) server.getListenAddress()).getPort();
            client.connectTo(new InetSocketAddress("127.0.0.1", port));

            String setResult = client.sendCommand("set a");
            assert setResult.contains("java.lang.Exception: args count error.");

            setResult = client.sendCommand("set");
            assert setResult.contains("var name undefined.");

            setResult = client.sendCommand("set a=asd");
            assert StringUtils.equals(setResult, "");
            setResult = client.sendCommand("get a");
            assert StringUtils.equals(setResult, "asd");
        }
    }
}
