/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.net.mqtt.message.MqttMessage;

/**
 * Composite MQTT codec that combines {@link MqttDecoder} and {@link MqttEncoder}
 * into a single bidirectional handler.
 * <p>
 * RCV direction: {@link net.hasor.neta.bytebuf.ByteBuf} → {@link MqttMessage} (via {@link MqttDecoder})<br>
 * SND direction: {@link MqttMessage} → {@link net.hasor.neta.bytebuf.ByteBuf} (via {@link MqttEncoder})
 * <p>
 * This is the recommended entry point for MQTT pipeline setup:
 * <pre>
 *   manager.connectSync(address, ctx -&gt; {
 *       ctx.addLast("mqtt", new MqttDuplex());
 *       ctx.addLast("handler", myMqttHandler);
 *   }, config);
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttDecoder
 * @see MqttEncoder
 * @see MqttMessage
 */
public class MqttDuplex implements ProtoDuplex<ByteBuf, MqttMessage, MqttMessage, ByteBuf> {
    private final MqttDecoder decoder;
    private final MqttEncoder encoder;

    /**
     * Creates a duplexer that defaults to MQTT 3.1.1.
     */
    public MqttDuplex() {
        this(new MqttDecoder(), new MqttEncoder());
    }

    /**
     * Creates a duplexer with the given default version.
     * @param defaultVersion the default version
     */
    public MqttDuplex(MqttVersion defaultVersion) {
        this(new MqttDecoder(defaultVersion), new MqttEncoder(defaultVersion));
    }

    /**
     * Creates a duplexer with the given packet limit.
     * @param maxPacketLength maximum size of one packet
     */
    public MqttDuplex(int maxPacketLength) {
        this(new MqttDecoder(maxPacketLength), new MqttEncoder());
    }

    /**
     * Creates a duplexer from the given decoder and encoder.
     * @param decoder the decoder
     * @param encoder the encoder
     */
    public MqttDuplex(MqttDecoder decoder, MqttEncoder encoder) {
        this.decoder = decoder;
        this.encoder = encoder;
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
        this.decoder.onInit(name, rcvSize, context);
        this.encoder.onInit(name, sndSize, context);
    }

    @Override
    public void onActive(ProtoContext context) throws Throwable {
        this.decoder.onActive(context);
        this.encoder.onActive(context);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,//
            ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<MqttMessage> rcvDown,//
            ProtoRcvQueue<MqttMessage> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws Throwable {
        if (isRcv) {
            return this.decoder.onMessage(context, rcvUp, rcvDown);
        } else {
            return this.encoder.onMessage(context, sndUp, sndDown);
        }
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
        return isRcv ? this.decoder.onEvent(context, event) : this.encoder.onEvent(context, event);
    }

    @Override
    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder eh) throws Throwable {
        return isRcv ? this.decoder.onError(context, error, eh) : this.encoder.onError(context, error, eh);
    }

    @Override
    public void onClose(ProtoContext context) {
        this.decoder.onClose(context);
        this.encoder.onClose(context);
    }
}
