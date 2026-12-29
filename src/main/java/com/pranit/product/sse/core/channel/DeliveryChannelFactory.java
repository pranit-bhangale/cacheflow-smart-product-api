package com.pranit.product.sse.core.channel;

import com.pranit.product.sse.api.DeliveryMode;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

/**
 * Open/Closed factory mapping {@link DeliveryMode} to a {@link DeliveryChannel} strategy.
 * New modes can be registered without modifying {@code SseEngine} or {@code StreamSession}.
 */
public final class DeliveryChannelFactory {

    private final Map<DeliveryMode, ChannelCreator> creators = new EnumMap<>(DeliveryMode.class);

    public DeliveryChannelFactory() {
        register(DeliveryMode.STRICT, new ChannelCreator() {

            @Override
            public <E> DeliveryChannel<E> create(int bufferedCapacity) {
                return new StrictDeliveryChannel<>();
            }
        });
        register(DeliveryMode.BUFFERED, BufferedDeliveryChannel::new);
    }

    public void register(DeliveryMode mode, ChannelCreator creator) {
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(creator, "creator must not be null");
        creators.put(mode, creator);
    }

    public <E> DeliveryChannel<E> create(DeliveryMode mode, int bufferedCapacity) {
        Objects.requireNonNull(mode, "mode must not be null");
        ChannelCreator creator = creators.get(mode);
        if (creator == null) throw new IllegalArgumentException("Unsupported delivery mode: " + mode);
        return creator.create(bufferedCapacity);
    }

    @FunctionalInterface
    public interface ChannelCreator {
        <E> DeliveryChannel<E> create(int bufferedCapacity);
    }
}
