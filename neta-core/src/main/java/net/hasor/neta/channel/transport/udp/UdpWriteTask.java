/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.udp;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.SoSndContext;

/**
 * Concrete datagram send task used by plain UDP channels.
 * <p>The transport strategy is straightforward:
 * <ul>
 *   <li>Server-side channels share a socket and reply from the local IP of the logical channel.</li>
 *   <li>Clients always send to the configured peer, even when receiving from other addresses.</li>
 * </ul>
 * <p>Queue management, retry handling, and exception mapping remain centralized in
 * {@link AbstractUdpWriteTask}; this class only supplies the UDP-specific send adaptation.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see AbstractUdpWriteTask
 * @see net.hasor.neta.channel.SoSndContext
 */
public class UdpWriteTask extends AbstractUdpWriteTask {
    private final DatagramChannel udpChannel;
    private final UdpTransport    listener;

    /**
     * Create a plain UDP write task.
     * @param netChannel the framework channel
     * @param channel the underlying DatagramChannel
     * @param wContext the send context
     * @param context the runtime context service
     */
    public UdpWriteTask(NetChannel netChannel, DatagramChannel channel, SoSndContext wContext, SoContextService context) {
        super(netChannel, wContext, context);
        this.udpChannel = channel;
        this.listener = netChannel.getListen() instanceof UdpNetListen udp ? udp.transport() : null;
    }

    /**
     * Determine whether the underlying UDP channel is still usable.
     * @return true if it is open
     */
    @Override
    protected boolean isChannelOpen() {
        return this.udpChannel.isOpen();
    }

    /**
     * Perform one UDP send.
     * @param data the payload to send
     * @return the number of bytes written this time
     * @throws IOException if an I/O error occurs during sending
     */
    @Override
    protected int doSend(byte[] data) throws IOException {
        ByteBuffer packet = ByteBuffer.wrap(data);
        if (this.udpChannel.isConnected()) {
            return this.udpChannel.write(packet);
        }

        SocketAddress target = this.getNetChannel().getRemoteAddr();
        if (this.listener != null) {
            return this.listener.send(packet, this.getNetChannel().getLocalAddr(), target);
        }
        return this.udpChannel.send(packet, target);
    }
}
