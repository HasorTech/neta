/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.protobuf;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.*;
import com.google.protobuf.*;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.*;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.base64.Base64Utils;

final class ProtobufSchemaImpl implements ProtobufSchema {
    private final Map<String, MethodDescriptor> methods  = new HashMap<>();
    private final Map<String, Descriptor>       messages = new HashMap<>();

    ProtobufSchemaImpl(InputStream stream) throws IOException {
        Map<String, FileDescriptor> files = new HashMap<>();
        for (var file : List.of(StructProto.getDescriptor(), TimestampProto.getDescriptor(), EmptyProto.getDescriptor())) {
            files.put(file.getName(), file);
        }
        var pending = new ArrayList<>(FileDescriptorSet.parseFrom(stream).getFileList());
        while (!pending.isEmpty()) {
            int count = pending.size();
            for (var it = pending.iterator(); it.hasNext(); ) {
                var proto = it.next();
                if (!files.keySet().containsAll(proto.getDependencyList())) {
                    continue;
                }
                var dependencies = proto.getDependencyList().stream().map(files::get).toArray(FileDescriptor[]::new);
                try {
                    files.put(proto.getName(), FileDescriptor.buildFrom(proto, dependencies));
                } catch (DescriptorValidationException e) {
                    throw new IOException("Invalid Protobuf file " + proto.getName(), e);
                }
                it.remove();
            }
            if (count == pending.size()) {
                throw new IOException("Unresolved Protobuf imports for " + pending.get(0).getName());
            }
        }
        Map<String, Descriptor> aliases = new HashMap<>();
        for (var file : files.values()) {
            for (var service : file.getServices()) {
                for (var method : service.getMethods()) {
                    methods.put(method.getFullName(), method);
                }
            }
            for (var type : file.getMessageTypes()) {
                register(type, aliases);
            }
        }
        // Always prefer full names. Expose a short name only when it identifies one message.
        aliases.forEach((name, type) -> {
            if (type != null) {
                messages.putIfAbsent(name, type);
            }
        });
    }

    private void register(Descriptor type, Map<String, Descriptor> aliases) {
        messages.put(type.getFullName(), type);
        aliases.put(type.getName(), aliases.containsKey(type.getName()) ? null : type);
        for (var nested : type.getNestedTypes()) {
            register(nested, aliases);
        }
    }

    private MethodDescriptor method(String name) {
        MethodDescriptor method = methods.get(name);
        if (method == null) {
            throw new IllegalArgumentException("Unknown Protobuf method " + name);
        }
        return method;
    }

    @Override
    public String requestType(String method) {
        return method(method).getInputType().getFullName();
    }

    @Override
    public String responseType(String method) {
        return method(method).getOutputType().getFullName();
    }

    private Descriptor descriptor(String type) {
        Descriptor description = messages.get(type);
        if (description == null) {
            throw new BadFrameException("Unknown Protobuf message " + type);
        }
        return description;
    }

    @Override
    public byte[] encode(String type, Map<String, ?> fields) {
        return build(descriptor(type), fields).toByteArray();
    }

    @Override
    public Map<String, Object> decode(String type, byte[] payload) throws IOException {
        return unpack(DynamicMessage.parseFrom(descriptor(type), payload));
    }

    private static Message build(Descriptor type, Map<?, ?> fields) {
        var result = DynamicMessage.newBuilder(type);
        for (FieldDescriptor field : type.getFields()) {
            String key = field.getJsonName();
            if (!fields.containsKey(key)) {
                continue;
            }
            Object value = fields.get(key);
            if (field.isMapField()) {
                for (var entry : ((Map<?, ?>) value).entrySet()) {
                    var pair = new HashMap<String, Object>();
                    pair.put("key", entry.getKey());
                    pair.put("value", entry.getValue());
                    result.addRepeatedField(field, build(field.getMessageType(), pair));
                }
            } else if (field.isRepeated()) {
                for (Object child : (List<?>) value) {
                    result.addRepeatedField(field, toWire(field, child));
                }
            } else {
                var group = field.getContainingOneof();
                if (group != null && result.hasOneof(group)) {
                    throw new BadFrameException("Conflicting fields for " + group.getFullName());
                }
                result.setField(field, toWire(field, value));
            }
        }
        return result.build();
    }

    private static Object toWire(FieldDescriptor field, Object value) {
        return switch (field.getJavaType()) {
            case BYTE_STRING -> ByteString.copyFrom(Base64Utils.fromBase64(((String) value).replace('-', '+').replace('_', '/')));
            case BOOLEAN -> {
                if (value instanceof String key && field.getContainingType().getOptions().getMapEntry() && "key".equals(field.getName())) {
                    if (!"true".equals(key) && !"false".equals(key)) {
                        throw new BadFrameException("Invalid boolean map key");
                    }
                    yield Boolean.valueOf(key);
                }
                yield value;
            }
            case INT -> switch (field.getType()) {
                case UINT32, FIXED32 -> Integer.parseUnsignedInt(value.toString());
                default -> new BigDecimal(value.toString()).intValueExact();
            };
            case LONG -> switch (field.getType()) {
                case UINT64, FIXED64 -> Long.parseUnsignedLong(value.toString());
                default -> new BigDecimal(value.toString()).longValueExact();
            };
            case FLOAT -> ((Number) value).floatValue();
            case DOUBLE -> ((Number) value).doubleValue();
            case ENUM -> {
                var symbol = field.getEnumType().findValueByName((String) value);
                if (symbol == null) {
                    throw new BadFrameException("Unknown enum value for " + field.getFullName());
                }
                yield symbol;
            }
            case MESSAGE -> {
                Descriptor type = field.getMessageType();
                yield switch (type.getFullName()) {
                    case "google.protobuf.Value" -> build(type, valueFields(value));
                    case "google.protobuf.Struct" -> build(type, Map.of("fields", value));
                    case "google.protobuf.ListValue" -> build(type, Map.of("values", value));
                    case "google.protobuf.Timestamp" -> {
                        var time = Instant.parse((String) value);
                        yield build(type, Map.of("seconds", time.getEpochSecond(), "nanos", time.getNano()));
                    }
                    default -> build(type, (Map<?, ?>) value);
                };
            }
            default -> value;
        };
    }

    private static Map<String, ?> valueFields(Object value) {
        if (value == null) {
            return Map.of("nullValue", "NULL_VALUE");
        }
        String field = value instanceof Map ? "structValue" : value instanceof List ? "listValue" : value instanceof Boolean ? "boolValue" : value instanceof Number ? "numberValue" : "stringValue";
        return Map.of(field, value);
    }

    private static Map<String, Object> unpack(Message message) {
        Map<String, Object> fields = new LinkedHashMap<>();
        for (FieldDescriptor field : message.getDescriptorForType().getFields()) {
            String name = field.getJsonName();
            if (field.isMapField()) {
                var entries = new LinkedHashMap<String, Object>();
                for (Object entry : (List<?>) message.getField(field)) {
                    Map<String, Object> pair = unpack((Message) entry);
                    entries.put(String.valueOf(pair.get("key")), pair.get("value"));
                }
                fields.put(name, entries);
            } else if (field.isRepeated()) {
                List<Object> values = new ArrayList<>();
                for (Object child : (List<?>) message.getField(field)) {
                    values.add(fromWire(field, child));
                }
                fields.put(name, values);
            } else if (!field.hasPresence() || message.hasField(field)) {
                fields.put(name, fromWire(field, message.getField(field)));
            }
        }
        return fields;
    }

    private static Object fromWire(FieldDescriptor field, Object value) {
        switch (field.getType()) {
            case UINT32, FIXED32 -> {
                return Integer.toUnsignedLong((int) value);
            }
            case UINT64, FIXED64 -> {
                return new BigInteger(Long.toUnsignedString((long) value));
            }
        }
        if (value instanceof EnumValueDescriptor symbol) {
            return symbol.getName();
        }
        if (value instanceof ByteString bytes) {
            return Base64Utils.toBase64(bytes.toByteArray());
        }
        if (!(value instanceof Message message)) {
            return value;
        }
        var fields = unpack(message);
        return switch (message.getDescriptorForType().getFullName()) {
            case "google.protobuf.Struct" -> fields.get("fields");
            case "google.protobuf.ListValue" -> fields.get("values");
            case "google.protobuf.Timestamp" -> Instant.ofEpochSecond((long) fields.get("seconds"), (int) fields.get("nanos")).toString();
            case "google.protobuf.Value" -> {
                if (fields.isEmpty()) {
                    throw new BadFrameException("Missing Protobuf Value variant");
                }
                yield fields.containsKey("nullValue") ? null : fields.values().iterator().next();
            }
            default -> fields;
        };
    }
}
