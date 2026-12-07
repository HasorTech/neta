/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.routing;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaderUtils;
import net.hasor.neta.codec.http.HttpHeaderValues;
import net.hasor.neta.codec.http.h2.Http2ConnectionPreface;

/**
 * Cleartext HTTP aggregate route selector.
 * <p>
 * This selector reads the received cleartext bytes before the flow enters a concrete HTTP codec branch and returns the branch key for HTTP/1.1, HTTP/2 prior knowledge, or h2c upgrade.
 * This selector can determine these three entry traffic types on the same TCP port.
 * Install {@link HttpRouteDecoder} before it to release input slots while a fragmented prefix arrives.
 * <p>
 * Overall flow:
 * <pre>
 *   inbound TCP bytes
 *         v
 *   +------------------------+
 *   | HttpAggregatorRoute    |
 *   | inspect first bytes    |
 *   | inspect request head   |
 *   +------------------------+
 *      |          |          |
 *      |          |          +--> BRANCH_H1  --> HttpServerDuplexe --> HttpRequestAggregator --> handler
 *      |          |
 *      |          +-------------> BRANCH_H2C --> HttpServerDuplexe --> H2CUpgradeServerDuplexe --> handler
 *      |
 *      +------------------------> BRANCH_H2  --> Http2FrameDuplex --> Http2ObjectDuplex --> HttpServerDuplexeAggregator --> handler
 * </pre>
 * The upgrade request on the h2c path forms a one-time switching seed.
 * The following preface, SETTINGS, and SETTINGS ACK frames enter the switched HTTP/2 processing path.
 * <p>
 * Decision rules:
 * <ul>
 *   <li>returns {@code null} when the current bytes are still insufficient for a decision;</li>
 *   <li>returns {@value #BRANCH_H2} when the full HTTP/2 client connection preface matches;</li>
 *   <li>returns {@value #BRANCH_H2C} when the complete HTTP/1.1 request head contains a valid {@code Upgrade: h2c}, the {@code Connection} header declares both {@code Upgrade} and {@code HTTP2-Settings}, and {@code HTTP2-Settings} appears exactly once;</li>
 *   <li>returns {@value #BRANCH_H1} for all other cleartext HTTP traffic.</li>
 * </ul>
 * <p>
 * Typical usage example:
 * <pre>
 *   ProtoRoutingBuilder&lt;ByteBuf, ByteBuf&gt; routing = ProtoHelper.typedRoutingAsStatic(new HttpAggregatorRoute());
 *   ProtoRoutingControl routingControl = routing.control();
 *   routing.branchByInitializer(HttpRouteKey.BRANCH_H2, branch -&gt; {
 *       branch.addLast("h2-frame", new Http2FrameDuplex(true));
 *       branch.addLast("h2-object", new Http2ObjectDuplex(true, routingControl));
 *       branch.nextPartition("h2-stream", new Http2ObjectPartitionSelector(), partition -&gt; {
 *           Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
 *           partition.policy(policy).byDefault(controlCtx -&gt;
 *               controlCtx.addLast("h2-lifecycle", new Http2ObjectStreamManager(partition.control(), policy)))
 *               .byInitializer(partitionCtx -&gt; partitionCtx.addLast("h2-aggregator", new HttpServerDuplexeAggregator(1048576)));
 *       });
 *       branch.addLastDecoder("h2-handler", new HttpDispatchHandler(false));
 *   });
 *   routing.branchByInitializer(HttpRouteKey.BRANCH_H2C, branch -&gt; {
 *       branch.addLast("http-codec", new HttpServerDuplexe(4096, 8192, 8192));
 *       branch.addLast("h2c-upgrade", new H2CUpgradeServerDuplexe(routingControl));
 *   });
 *   routing.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -&gt; {
 *       branch.addLast("http-codec", new HttpServerDuplexe(4096, 8192, 8192));
 *       branch.addLastDecoder("http-aggregator", new HttpRequestAggregator(1048576));
 *       branch.addLastDecoder("http-handler", new HttpDispatchHandler(false));
 *   });
 *   ctx.addLastDecoder("http-probe", new HttpRouteDecoder(4096, 8192));
 *   ctx.addLast("http-detect", routing.build());
 * </pre>
 * <p>
 * This selector applies to cleartext TCP HTTP entries.
 * Use {@link HttpAggregatorOverTlsRoute} for aggregate routing on TLS entries.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-15
 */
public class HttpAggregatorRoute implements ProtoRoutingDataSelector<ByteBuf, ByteBuf>, HttpRouteKey {
    private static final Logger logger           = Logger.getLogger(HttpAggregatorRoute.class);
    /** Minimum number of bytes required for protocol detection. */
    private static final int    MIN_DETECT_BYTES = 4;

    /**
     * Returns the HTTP route branch key according to the currently received cleartext bytes.
     */
    @Override
    public String route(ProtoContext context, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> sndDown) {
        boolean printLog = context.getConfig().isPrintLog();
        // h2c detection depends on incoming data; delay the decision when the queue is still empty, such as during onActive.
        if (rcvUp.queueSize() == 0) {
            return null;
        }

        while (rcvUp.hasMore()) {
            ByteBuf first = rcvUp.peekMessage();
            if (first != null && first.readableBytes() > 0) {
                break;
            }

            rcvUp.skipMessage(1);
        }
        if (!rcvUp.hasMore()) {
            return null;
        }

        ByteBuf inspectBuf = ByteBufUtils.queueBuffer(rcvUp);
        if (inspectBuf.readableBytes() < MIN_DETECT_BYTES) {
            // A completed short head cannot be an HTTP/2 preface. Let HTTP/1 reject it.
            return findHeaderEnd(inspectBuf) >= 0 ? BRANCH_H1 : null;
        }

        int prefaceBytes = matchingPrefaceBytes(inspectBuf);
        String branch;
        if (prefaceBytes == Http2ConnectionPreface.CLIENT.length()) {
            branch = BRANCH_H2;
        } else if (prefaceBytes == inspectBuf.readableBytes()) {
            return null;
        } else if (isSimpleRequestLine(inspectBuf)) {
            branch = BRANCH_H1;
        } else if (shouldWaitForHttpHeaders(inspectBuf)) {
            return null;
        } else if (isH2cUpgrade(inspectBuf)) {
            branch = BRANCH_H2C;
        } else {
            branch = BRANCH_H1; // http/1.1
        }

        if (printLog) {
            logger.info("[H2C-DETECT] channel=" + context.getChannel().getChannelId() + " -> branch='" + branch + "'");
        }

        return branch;
    }

    private static int matchingPrefaceBytes(ByteBuf input) {
        String preface = Http2ConnectionPreface.CLIENT;
        int required = Math.min(input.readableBytes(), preface.length());
        int matched = 0;
        while (matched < required && input.getUInt8(matched) == preface.charAt(matched)) {
            matched++;
        }
        return matched;
    }

    /**
     * Determines whether the current first packet is a valid h2c upgrade request according to the complete request head.
     */
    private boolean isH2cUpgrade(ByteBuf inspectBuf) {
        if (!looksLikeHttpRequest(inspectBuf)) {
            return false;
        }

        int headerEnd = findHeaderEnd(inspectBuf);
        if (headerEnd < 0) {
            return false;
        }

        String requestHead = inspectBuf.getString(0, headerEnd, StandardCharsets.US_ASCII);
        String[] lines = requestHead.split("\\r?\\n");
        if (lines.length == 0) {
            return false;
        }
        if (!StringUtils.upperCase(lines[0], Locale.ROOT).endsWith("HTTP/1.1")) {
            return false;
        }

        String upgrade = null;
        List<String> connectionFields = null;
        int settingsCount = 0;

        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            int idx = line.indexOf(':');
            if (idx <= 0) {
                continue;
            }

            String name = StringUtils.lowerCase(line.substring(0, idx).trim(), Locale.ROOT);
            String value = line.substring(idx + 1).trim();
            if (StringUtils.equals(HttpHeaderNames.UPGRADE, name)) {
                upgrade = value;
            } else if (StringUtils.equals(HttpHeaderNames.CONNECTION, name)) {
                if (connectionFields == null) {
                    connectionFields = new ArrayList<>(2);
                }
                connectionFields.add(value);
            } else if (StringUtils.equals(HttpHeaderNames.HTTP2_SETTINGS, name)) {
                settingsCount++;
            } else if (StringUtils.equals(HttpHeaderNames.TRANSFER_ENCODING, name) && HttpHeaderUtils.hasTransferCodingOtherThanChunked(value)) {
                // HTTP/1 framing removes chunked only. Leave other codings to the HTTP/1 route.
                return false;
            }
        }

        if (!StringUtils.equalsIgnoreCase(HttpHeaderValues.H2C, upgrade)) {
            return false;
        }
        if (settingsCount != 1 || connectionFields == null) {
            return false;
        }

        try {
            Set<String> options = HttpHeaderUtils.connectionOptionsFromValues(connectionFields);
            return options.contains(HttpHeaderValues.UPGRADE) && options.contains(HttpHeaderNames.HTTP2_SETTINGS);
        } catch (HttpBadRequestException ignored) {
            // Let the HTTP/1 decoder handle the malformed request on its usual route.
            return false;
        }
    }

    /**
     * Determines whether the current bytes already look like an HTTP/1.x request and are still waiting for a complete request head.
     */
    private boolean shouldWaitForHttpHeaders(ByteBuf inspectBuf) {
        return looksLikeHttpRequest(inspectBuf) && findHeaderEnd(inspectBuf) < 0;
    }

    // HTTP/0.9 has no header terminator. The selected decoder still validates the target.
    private boolean isSimpleRequestLine(ByteBuf input) {
        if (input.getByte(0) != 'G' || input.getByte(1) != 'E' || input.getByte(2) != 'T' || input.getByte(3) != ' ') {
            return false;
        }

        for (int i = 4; i < input.readableBytes(); i++) {
            int value = input.getUInt8(i);
            if (value == ' ') {
                return false;
            }
            if (value == '\n') {
                return true;
            }
        }

        return false;
    }

    /**
     * Determines whether the first byte matches the starting pattern of an uppercase HTTP method name.
     */
    private boolean looksLikeHttpRequest(ByteBuf inspectBuf) {
        int b0 = inspectBuf.getByte(0) & 0xFF;
        return b0 >= 0x41 && b0 <= 0x5A;
    }

    /**
     * Finds the first empty line after the request line, accepting CRLF or LF like the HTTP decoder.
     */
    private int findHeaderEnd(ByteBuf inspectBuf) {
        int readable = inspectBuf.readableBytes();
        int lineStart = 0;
        boolean initial = true;

        for (int i = 0; i < readable; i++) {
            if (inspectBuf.getByte(i) == '\n') {
                int end = i > lineStart && inspectBuf.getByte(i - 1) == '\r' ? i - 1 : i;
                if (!initial && end == lineStart) {
                    return i + 1;
                }

                initial = false;
                lineStart = i + 1;
            }
        }

        return -1;
    }

}
