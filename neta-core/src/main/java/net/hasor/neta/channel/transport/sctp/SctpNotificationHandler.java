/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import com.sun.nio.sctp.*;
import net.hasor.neta.channel.SoContextService;

/**
 * Adapter that handles SCTP protocol notifications such as association changes and shutdowns.
 * <p>This class converts native SCTP notifications into network events inside the Neta framework.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
final class SctpNotificationHandler extends AbstractNotificationHandler<SctpChannel> {
    static final SctpNotificationHandler INSTANCE = new SctpNotificationHandler();

    private SctpNotificationHandler() {
    }

    /**
     * Handle an association change notification.
     * @param notification the SCTP notification object
     * @param channel the affected channel
     * @return always returns continue
     */
    @Override
    public HandlerResult handleNotification(AssociationChangeNotification notification, SctpChannel channel) {
        fireEvent(channel, notification);
        return HandlerResult.CONTINUE;
    }

    /**
     * Handle a peer address change notification.
     * @param notification the SCTP notification object
     * @param channel the affected channel
     * @return always returns continue
     */
    @Override
    public HandlerResult handleNotification(PeerAddressChangeNotification notification, SctpChannel channel) {
        fireEvent(channel, notification);
        return HandlerResult.CONTINUE;
    }

    /**
     * Handle a send-failed notification.
     * @param notification the SCTP notification object
     * @param channel the affected channel
     * @return always returns continue
     */
    @Override
    public HandlerResult handleNotification(SendFailedNotification notification, SctpChannel channel) {
        fireEvent(channel, notification);
        return HandlerResult.CONTINUE;
    }

    /**
     * Handle a shutdown notification and trigger the channel-close event at the same time.
     * @param notification the SCTP notification object
     * @param channel the affected channel
     * @return returns stop-processing
     */
    @Override
    public HandlerResult handleNotification(ShutdownNotification notification, SctpChannel channel) {
        fireEvent(channel, notification);
        ((SoContextService) channel.getContext()).notifyChannelClose(channel.getChannelId(), true);
        return HandlerResult.RETURN;
    }

    private static void fireEvent(SctpChannel channel, Notification notification) {
        channel.fireEvent(SctpNotificationEvent.class, new SctpNotificationEvent(notification));
    }
}
