package com.pranit.product.sse.config;

import com.pranit.product.sse.core.channel.DeliveryChannelFactory;
import com.pranit.product.sse.core.lifecycle.ModeParameter;
import com.pranit.product.sse.core.lifecycle.StreamingEngine;
import com.pranit.product.sse.web.DeliveryModeResolver;
import com.pranit.product.sse.web.StreamRegistry;
import com.pranit.product.sse.web.StreamingMetadataResolver;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the SSE streaming components with per-mode configuration and overridable beans.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(StreamingProperties.class)
public class StreamingConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public DeliveryChannelFactory deliveryChannelFactory() {
        return new DeliveryChannelFactory();
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamingEngine sseEngine(StreamingProperties properties, DeliveryChannelFactory channelFactory) {
        return new StreamingEngine(properties.maxConnection(), mode -> {
            StreamingProperties.ModeSettings settings = properties.forMode(mode);
            return ModeParameter.builder()
                    .queueCapacity(settings.queueCapacity())
                    .heartbeatInterval(settings.heartbeatInterval())
                    .maxPauseDuration(settings.maxPauseDuration())
                    .build();
        }, channelFactory
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public DeliveryModeResolver deliveryModeResolver(StreamingProperties properties) {
        return new DeliveryModeResolver(properties.defaultMode());
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamingMetadataResolver streamingMetadataResolver() {
        return new StreamingMetadataResolver();
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamRegistry streamRegistry() {
        return new StreamRegistry();
    }
}
