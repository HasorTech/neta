/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;

abstract class ProtoPartitionTestSupport extends AbstractStackTest {
    static ManagedPartitionChannel openChannel(int port, ProtoInitializer initializer) throws Throwable {
        NetManager manager = new NetManager();
        VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(port), initializer, new VrtSoConfig());
        return new ManagedPartitionChannel(manager, channel);
    }

    static List<PartitionMessage> subscribeOutbound(VrtChannel channel) {
        List<PartitionMessage> outbound = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, data -> outbound.add((PartitionMessage) data.getData()));
        return outbound;
    }

    static final class ManagedPartitionChannel {
        private final NetManager manager;
        private final VrtChannel channel;

        ManagedPartitionChannel(NetManager manager, VrtChannel channel) {
            this.manager = manager;
            this.channel = channel;
        }

        void close() throws Throwable {
            this.manager.shutdown();
        }

        public NetManager getManager() {
            return this.manager;
        }

        public VrtChannel getChannel() {
            return this.channel;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ManagedPartitionChannel other
                && java.util.Objects.equals(this.manager, other.manager)
                && java.util.Objects.equals(this.channel, other.channel);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.manager);
            hash = 31 * hash + java.util.Objects.hashCode(this.channel);
            return hash;
        }

        @Override
        public String toString() {
            return "ManagedPartitionChannel[manager=" + this.manager + ", channel=" + this.channel + "]";
        }
    }

    static class MessagePartitionSelector implements ProtoPartitionSelector {
        @Override
        public PartitionKey route(ProtoContext context, PartitionDataKind kind, Object data) {
            switch (kind) {
                case Event:
                    Object eventData = ((SoEvent) data).getData();
                    if (!(eventData instanceof Number)) {
                        return null;
                    }
                    int partitionId = ((Number) eventData).intValue();
                    return partitionId <= 0 ? null : PartitionKey.newKey(partitionId);
                case Message:
                    PartitionMessage message = (PartitionMessage) data;
                    return message == null || message.getPartitionId() <= 0 ? null : PartitionKey.newKey(message.getPartitionId());
                default:
                    return null;
            }
        }
    }

    static class DefaultAwareMessagePartitionSelector extends MessagePartitionSelector {
        @Override
        public PartitionKey route(ProtoContext context, PartitionDataKind kind, Object data) {
            PartitionKey routeKey = super.route(context, kind, data);
            if (routeKey != null) {
                return routeKey;
            }

            switch (kind) {
                case Event:
                    Object eventData = ((SoEvent) data).getData();
                    if (eventData instanceof Number && ((Number) eventData).intValue() == 0) {
                        return PartitionKey.defaultKey();
                    }
                    return null;
                case Message:
                    PartitionMessage message = (PartitionMessage) data;
                    return message != null && message.getPartitionId() == 0 ? PartitionKey.defaultKey() : null;
                default:
                    return null;
            }
        }
    }

    static class CollectingHandler implements ProtoHandler<PartitionMessage, Object> {
        private final StringBuilder builder = new StringBuilder();

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<Object> dst) throws Throwable {
            while (src.hasMore()) {
                PartitionMessage item = src.takeMessage();
                builder.append(item.getBody());
                if (item.isTerminal()) {
                    PartitionKey holder = PartitionKey.findKey(context);
                    Integer partitionId = this.resolvePartitionId(holder);

                    context.sendData(new PartitionMessage(partitionId == null ? 0 : partitionId, builder.toString(), true)).onFailed(failed -> context.getChannel().closeNow());
                    builder.setLength(0);
                }
            }
            return ProtoStatus.Next;
        }

        private Integer resolvePartitionId(PartitionKey holder) {
            if (holder == null || holder.getKey() == null || PartitionKey.defaultKey().equals(holder)) {
                return null;
            }
            return Integer.valueOf(String.valueOf(holder));
        }
    }

    static class EventClosingCollectHandler extends CollectingHandler {
        private final ProtoPartitionControl[] controlRef;

        EventClosingCollectHandler(ProtoPartitionControl[] controlRef) {
            this.controlRef = controlRef;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            Object eventData = event.getData();
            if (!(eventData instanceof Integer) || this.controlRef[0] == null) {
                return true;
            }

            PartitionKey currentKey = PartitionKey.findKey(context);
            return currentKey == null || this.controlRef[0].requestClose(currentKey);
        }
    }

    static class EventEchoHandler implements ProtoDuplex<PartitionMessage, PartitionMessage, PartitionMessage, PartitionMessage> {
        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
            Object eventData = event.getData();
            if (eventData instanceof Number) {
                int partitionId = ((Number) eventData).intValue();
                context.sendData(new PartitionMessage(partitionId, "EVENT-" + partitionId, true)).onFailed(failed -> context.getChannel().closeNow());
                return false;
            }

            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<PartitionMessage> rcvUp, ProtoSndQueue<PartitionMessage> rcvDown, ProtoRcvQueue<PartitionMessage> sndUp, ProtoSndQueue<PartitionMessage> sndDown) {
            if (isRcv) {
                if (rcvUp.hasMore() && rcvDown.hasSlot()) {
                    rcvDown.offerMessage(rcvUp.takeMessage(1));
                }
            } else {
                if (sndUp.hasMore() && sndDown.hasSlot()) {
                    sndDown.offerMessage(sndUp.takeMessage(1));
                }
            }
            return ProtoStatus.Next;
        }
    }

    static final class EventRecordHandler implements ProtoHandler<PartitionMessage, PartitionMessage> {
        private final List<Integer> eventTrace;

        EventRecordHandler(List<Integer> eventTrace) {
            this.eventTrace = eventTrace;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            Object eventData = event.getData();
            if (eventData instanceof Integer) {
                this.eventTrace.add((Integer) eventData);
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<PartitionMessage> dst) {
            if (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(src.takeMessage(1));
            }
            return ProtoStatus.Next;
        }

        public List<Integer> getEventTrace() {
            return this.eventTrace;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof EventRecordHandler other
                && java.util.Objects.equals(this.eventTrace, other.eventTrace);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.eventTrace);
        }

        @Override
        public String toString() {
            return "EventRecordHandler[eventTrace=" + this.eventTrace + "]";
        }
    }

    static final class UnmatchedMessagesRecordHandler implements ProtoHandler<PartitionMessage, PartitionMessage> {
        private final List<UnmatchedEventSnapshot> droppedTrace;

        UnmatchedMessagesRecordHandler(List<UnmatchedEventSnapshot> droppedTrace) {
            this.droppedTrace = droppedTrace;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            Object eventData = event.getData();
            if (eventData instanceof PartitionUnmatchedEvent unmatchedEvent) {
                List<PartitionMessage> messages = new ArrayList<PartitionMessage>(unmatchedEvent.getMessages().size());

                for (Object message : unmatchedEvent.getMessages()) {
                    messages.add((PartitionMessage) message);
                }
                this.droppedTrace.add(new UnmatchedEventSnapshot(unmatchedEvent.getPartitionKey(), messages));
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<PartitionMessage> dst) {
            if (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(src.takeMessage(1));
            }
            return ProtoStatus.Next;
        }

        public List<UnmatchedEventSnapshot> getDroppedTrace() {
            return this.droppedTrace;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof UnmatchedMessagesRecordHandler other
                && java.util.Objects.equals(this.droppedTrace, other.droppedTrace);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.droppedTrace);
        }

        @Override
        public String toString() {
            return "UnmatchedMessagesRecordHandler[droppedTrace=" + this.droppedTrace + "]";
        }
    }

    static final class UnmatchedEventSnapshot {
        private final PartitionKey partitionKey;
        private final List<PartitionMessage> messages;

        UnmatchedEventSnapshot(PartitionKey partitionKey, List<PartitionMessage> messages) {
            this.partitionKey = partitionKey;
            this.messages = messages;
        }

        public PartitionKey getPartitionKey() {
            return this.partitionKey;
        }

        public List<PartitionMessage> getMessages() {
            return this.messages;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof UnmatchedEventSnapshot other
                && java.util.Objects.equals(this.partitionKey, other.partitionKey)
                && java.util.Objects.equals(this.messages, other.messages);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.partitionKey);
            hash = 31 * hash + java.util.Objects.hashCode(this.messages);
            return hash;
        }

        @Override
        public String toString() {
            return "UnmatchedEventSnapshot[partitionKey=" + this.partitionKey + ", messages=" + this.messages + "]";
        }
    }

    static class ByteBufPassThroughHandler implements ProtoHandler<ByteBuf, ByteBuf> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(src.takeMessage(1));
            }
            return ProtoStatus.Next;
        }
    }

    static final class ByteBufUnmatchedRecordHandler implements ProtoHandler<ByteBuf, ByteBuf> {
        private final List<ByteBuf> observedBuffers;

        ByteBufUnmatchedRecordHandler(List<ByteBuf> observedBuffers) {
            this.observedBuffers = observedBuffers;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            Object eventData = event.getData();
            if (eventData instanceof PartitionUnmatchedEvent unmatchedEvent) {
                for (Object message : unmatchedEvent.getMessages()) {
                    this.observedBuffers.add((ByteBuf) message);
                }
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(src.takeMessage(1));
            }
            return ProtoStatus.Next;
        }

        public List<ByteBuf> getObservedBuffers() {
            return this.observedBuffers;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ByteBufUnmatchedRecordHandler other
                && java.util.Objects.equals(this.observedBuffers, other.observedBuffers);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.observedBuffers);
        }

        @Override
        public String toString() {
            return "ByteBufUnmatchedRecordHandler[observedBuffers=" + this.observedBuffers + "]";
        }
    }

    static class PassThroughEncoder implements ProtoHandler<PartitionMessage, PartitionMessage> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<PartitionMessage> dst) {
            dst.offerMessage(src.takeMessage(src.queueSize()));
            return ProtoStatus.Next;
        }
    }

    static class EventStopHandler implements ProtoHandler<PartitionMessage, Object> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<Object> dst) {
            dst.offerMessage(src.takeMessage(src.queueSize()));
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            return false;
        }
    }

    static class SplitOutputHandler implements ProtoHandler<PartitionMessage, Object> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<Object> dst) {
            while (src.hasMore()) {
                PartitionMessage item = src.takeMessage();
                dst.offerMessage(new PartitionMessage(item.getPartitionId(), item.getBody() + "-1", false));
                dst.offerMessage(new PartitionMessage(item.getPartitionId(), item.getBody() + "-2", false));
            }
            return ProtoStatus.Next;
        }
    }

    static final class DownstreamCollectHandler implements ProtoHandler<PartitionMessage, PartitionMessage> {
        private final List<String> downstream;

        DownstreamCollectHandler(List<String> downstream) {
            this.downstream = downstream;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<PartitionMessage> dst) {
            while (src.hasMore()) {
                this.downstream.add(src.takeMessage().getBody());
            }
            return ProtoStatus.Next;
        }

        public List<String> getDownstream() {
            return this.downstream;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof DownstreamCollectHandler other
                && java.util.Objects.equals(this.downstream, other.downstream);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.downstream);
        }

        @Override
        public String toString() {
            return "DownstreamCollectHandler[downstream=" + this.downstream + "]";
        }
    }

    static final class BatchRecordHandler implements ProtoHandler<PartitionMessage, Object> {
        private final List<Integer> batchSizes;

        BatchRecordHandler(List<Integer> batchSizes) {
            this.batchSizes = batchSizes;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<Object> dst) {
            this.batchSizes.add(src.queueSize());
            src.skipMessage(src.queueSize());
            return ProtoStatus.Next;
        }

        public List<Integer> getBatchSizes() {
            return this.batchSizes;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof BatchRecordHandler other
                && java.util.Objects.equals(this.batchSizes, other.batchSizes);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.batchSizes);
        }

        @Override
        public String toString() {
            return "BatchRecordHandler[batchSizes=" + this.batchSizes + "]";
        }
    }

    static final class CountingHandler implements ProtoHandler<PartitionMessage, Object> {
        private final int[] branchCalls;

        CountingHandler(int[] branchCalls) {
            this.branchCalls = branchCalls;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<Object> dst) {
            this.branchCalls[0]++;
            src.skipMessage(src.queueSize());
            return ProtoStatus.Next;
        }

        public int[] getBranchCalls() {
            return this.branchCalls;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof CountingHandler other
                && java.util.Objects.equals(this.branchCalls, other.branchCalls);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(this.branchCalls);
        }

        @Override
        public String toString() {
            return "CountingHandler[branchCalls=" + this.branchCalls + "]";
        }
    }

    static final class PartitionMessage {
        private final int partitionId;
        private final String body;
        private final boolean terminal;

        PartitionMessage(int partitionId, String body, boolean terminal) {
            this.partitionId = partitionId;
            this.body = body;
            this.terminal = terminal;
        }

        public int getPartitionId() {
            return this.partitionId;
        }

        public String getBody() {
            return this.body;
        }

        public boolean isTerminal() {
            return this.terminal;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof PartitionMessage other
                && this.partitionId == other.partitionId
                && java.util.Objects.equals(this.body, other.body)
                && this.terminal == other.terminal;
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.partitionId);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            hash = 31 * hash + Boolean.hashCode(this.terminal);
            return hash;
        }

        @Override
        public String toString() {
            return "PartitionMessage[partitionId=" + this.partitionId + ", body=" + this.body + ", terminal=" + this.terminal + "]";
        }
    }
}
