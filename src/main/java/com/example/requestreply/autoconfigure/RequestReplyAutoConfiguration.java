package com.example.requestreply.autoconfigure;

import com.example.requestreply.api.ReplierSupport;
import com.example.requestreply.api.RequestReplyLogger;
import com.example.requestreply.api.RequestReplyService;
import com.example.requestreply.config.RequestReplyProperties;
import com.example.requestreply.core.CorrelationStore;
import com.example.requestreply.core.DefaultRequestReplyService;
import com.example.requestreply.core.InMemoryCorrelationStore;
import com.example.requestreply.core.ReplyAddressProvider;
import com.example.requestreply.core.Slf4jRequestReplyLogger;
import com.example.requestreply.core.TimeoutReaper;
import com.example.requestreply.transport.RequestReplyTransport;
import com.example.requestreply.transport.solace.SolaceRequestReplyTransport;

import com.solacesystems.jcsmp.JCSMPSession;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Wires the request/reply framework. All beans are {@code @ConditionalOnMissingBean}
 * so applications can override any piece (e.g. a distributed {@link CorrelationStore}
 * or a custom {@link RequestReplyLogger}).
 */
@AutoConfiguration
@ConditionalOnClass(JCSMPSession.class)
@ConditionalOnProperty(prefix = "requestreply", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(RequestReplyProperties.class)
public class RequestReplyAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public RequestReplyLogger requestReplyLogger() {
        return new Slf4jRequestReplyLogger();
    }

    @Bean
    @ConditionalOnMissingBean
    public CorrelationStore correlationStore() {
        return new InMemoryCorrelationStore();
    }

    @Bean
    @ConditionalOnMissingBean
    public ReplyAddressProvider replyAddressProvider(RequestReplyProperties properties) {
        return new ReplyAddressProvider(properties.getReplyTopicPrefix());
    }

    @Bean
    @ConditionalOnMissingBean
    public RequestReplyTransport requestReplyTransport(RequestReplyProperties properties,
                                                       ReplyAddressProvider replyAddressProvider,
                                                       RequestReplyLogger logger) {
        return new SolaceRequestReplyTransport(properties.getSolace(), replyAddressProvider, logger);
    }

    @Bean
    @ConditionalOnMissingBean
    public TimeoutReaper timeoutReaper(CorrelationStore store,
                                       RequestReplyLogger logger,
                                       RequestReplyProperties properties) {
        return new TimeoutReaper(store, logger, properties.getReaperSweepIntervalMs());
    }

    /**
     * The service starts (connects the transport, starts the reaper) as part of bean
     * creation and closes on context shutdown.
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public RequestReplyService requestReplyService(RequestReplyTransport transport,
                                                   CorrelationStore store,
                                                   ReplyAddressProvider replyAddressProvider,
                                                   RequestReplyLogger logger,
                                                   TimeoutReaper reaper) {
        DefaultRequestReplyService service =
                new DefaultRequestReplyService(transport, store, replyAddressProvider, logger, reaper);
        service.start();
        return service;
    }

    @Bean
    @ConditionalOnMissingBean
    public ReplierSupport replierSupport(RequestReplyTransport transport, RequestReplyLogger logger) {
        return new ReplierSupport(transport, logger);
    }
}
