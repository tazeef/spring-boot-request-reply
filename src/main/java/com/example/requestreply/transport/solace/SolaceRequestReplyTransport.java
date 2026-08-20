package com.example.requestreply.transport.solace;

import com.example.requestreply.api.RequestReplyLogger;
import com.example.requestreply.api.RequestReplyMessage;
import com.example.requestreply.config.RequestReplyProperties;
import com.example.requestreply.core.ReplyAddressProvider;
import com.example.requestreply.exception.TransportException;
import com.example.requestreply.transport.RequestReplyTransport;
import com.example.requestreply.transport.SolaceTopicMatcher;

import com.solacesystems.jcsmp.BytesMessage;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.JCSMPChannelProperties;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.JCSMPStreamingPublishCorrelatingEventHandler;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.SessionEventArgs;
import com.solacesystems.jcsmp.SessionEventHandler;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.Topic;
import com.solacesystems.jcsmp.XMLMessageConsumer;
import com.solacesystems.jcsmp.XMLMessageListener;
import com.solacesystems.jcsmp.XMLMessageProducer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Solace JCSMP implementation of {@link RequestReplyTransport}.
 *
 * <h3>Resilience</h3>
 * <ul>
 *   <li><b>Reconnect:</b> channel properties enable automatic reconnect with a bounded
 *       (or infinite) retry budget.</li>
 *   <li><b>Credential-change recovery:</b> a "Changed Credentials" disconnect surfaces as
 *       a session DOWN/RECONNECT event. With {@code reapplySubscriptions=true} JCSMP
 *       re-adds our reply subscription automatically after reconnect; this class also
 *       re-adds subscriptions defensively on the RECONNECTED event and logs every
 *       transition so operators can correlate them with broker events.</li>
 * </ul>
 *
 * <p>Header/metadata convention: correlation id uses the native SMF field; error
 * forwarding and content-type travel as user properties in the message's SDT map.
 */
public class SolaceRequestReplyTransport implements RequestReplyTransport {

    static final String PROP_ERROR = "rr_error";
    static final String PROP_ERROR_MSG = "rr_error_msg";
    static final String PROP_CONTENT_TYPE = "rr_content_type";
    static final String HEADER_PREFIX = "rr_h_";

    private final RequestReplyProperties.Solace config;
    private final ReplyAddressProvider replyAddressProvider;
    private final RequestReplyLogger logger;

    private final CopyOnWriteArrayList<RequestSubscription> requestSubscriptions = new CopyOnWriteArrayList<>();
    private final Map<String, Boolean> activeSubscriptions = new ConcurrentHashMap<>();

    private volatile Consumer<RequestReplyMessage> replyListener;
    private volatile JCSMPSession session;
    private volatile XMLMessageProducer producer;
    private volatile XMLMessageConsumer consumer;
    private volatile boolean started;

    public SolaceRequestReplyTransport(RequestReplyProperties.Solace config,
                                       ReplyAddressProvider replyAddressProvider,
                                       RequestReplyLogger logger) {
        this.config = config;
        this.replyAddressProvider = replyAddressProvider;
        this.logger = logger;
    }

    @Override
    public synchronized void start() {
        if (started) {
            return;
        }
        try {
            JCSMPProperties props = buildProperties();
            this.session = JCSMPFactory.onlyInstance().createSession(props, null, new EventHandler());
            this.session.connect();

            this.producer = session.getMessageProducer(new PublishEventHandler());
            this.consumer = session.getMessageConsumer(new MessageListener());

            // Subscribe to this instance's reply topic and start delivery.
            addSubscription(replyAddressProvider.replyTopic());
            for (RequestSubscription rs : requestSubscriptions) {
                addSubscription(rs.subscription());
            }
            this.consumer.start();

            started = true;
            logger.onTransportEvent("CONNECTED",
                    "host=" + config.getHost() + " vpn=" + config.getVpn()
                            + " replyTopic=" + replyAddressProvider.replyTopic());
        } catch (JCSMPException e) {
            throw new TransportException("Failed to start Solace transport", e);
        }
    }

    @Override
    public synchronized void stop() {
        started = false;
        try {
            if (consumer != null) {
                consumer.close();
            }
            if (producer != null) {
                producer.close();
            }
        } finally {
            if (session != null) {
                session.closeSession();
            }
        }
        logger.onTransportEvent("STOPPED", "replyTopic=" + replyAddressProvider.replyTopic());
    }

    @Override
    public boolean isConnected() {
        JCSMPSession s = this.session;
        return started && s != null && !s.isClosed();
    }

    @Override
    public String replyTopic() {
        return replyAddressProvider.replyTopic();
    }

    @Override
    public void publish(String topic, RequestReplyMessage message) {
        XMLMessageProducer p = this.producer;
        if (p == null) {
            throw new TransportException("Transport not started; call start() before publish()");
        }
        try {
            BytesMessage msg = JCSMPFactory.onlyInstance().createMessage(BytesMessage.class);
            byte[] payload = message.getPayload();
            msg.setData(payload == null ? new byte[0] : payload);

            if (message.getCorrelationId() != null) {
                msg.setCorrelationId(message.getCorrelationId());
            }
            if (message.getReplyTo() != null) {
                msg.setReplyTo(JCSMPFactory.onlyInstance().createTopic(message.getReplyTo()));
            }

            SDTMap sdt = JCSMPFactory.onlyInstance().createMap();
            if (message.getContentType() != null) {
                sdt.putString(PROP_CONTENT_TYPE, message.getContentType());
            }
            if (message.isError()) {
                sdt.putBoolean(PROP_ERROR, Boolean.TRUE);
                sdt.putString(PROP_ERROR_MSG, message.getErrorMessage());
            }
            for (Map.Entry<String, String> h : message.getHeaders().entrySet()) {
                sdt.putString(HEADER_PREFIX + h.getKey(), h.getValue());
            }
            msg.setProperties(sdt);

            Topic dest = JCSMPFactory.onlyInstance().createTopic(topic);
            p.send(msg, dest);
        } catch (JCSMPException e) {
            throw new TransportException("Failed to publish to '" + topic + "'", e);
        }
    }

    @Override
    public void setReplyListener(Consumer<RequestReplyMessage> listener) {
        this.replyListener = listener;
    }

    @Override
    public void subscribeRequests(String requestTopic, Consumer<RequestReplyMessage> handler) {
        requestSubscriptions.add(new RequestSubscription(requestTopic, handler));
        if (started) {
            addSubscription(requestTopic);
        }
    }

    // --- internals -------------------------------------------------------------

    private JCSMPProperties buildProperties() {
        JCSMPProperties props = new JCSMPProperties();
        props.setProperty(JCSMPProperties.HOST, config.getHost());
        props.setProperty(JCSMPProperties.VPN_NAME, config.getVpn());
        props.setProperty(JCSMPProperties.USERNAME, config.getUsername());
        props.setProperty(JCSMPProperties.PASSWORD, config.getPassword());
        props.setProperty(JCSMPProperties.REAPPLY_SUBSCRIPTIONS, config.isReapplySubscriptions());

        JCSMPChannelProperties channel =
                (JCSMPChannelProperties) props.getProperty(JCSMPProperties.CLIENT_CHANNEL_PROPERTIES);
        channel.setConnectRetries(config.getConnectRetries());
        channel.setReconnectRetries(config.getReconnectRetries());
        channel.setReconnectRetryWaitInMillis(config.getReconnectRetryWaitMs());
        return props;
    }

    private void addSubscription(String topic) {
        try {
            session.addSubscription(JCSMPFactory.onlyInstance().createTopic(topic));
            activeSubscriptions.put(topic, Boolean.TRUE);
        } catch (JCSMPException e) {
            throw new TransportException("Failed to add subscription '" + topic + "'", e);
        }
    }

    private void reapplyAllSubscriptions() {
        // Defensive re-add after reconnect, in case the broker dropped them.
        try {
            addSubscription(replyAddressProvider.replyTopic());
            for (RequestSubscription rs : requestSubscriptions) {
                addSubscription(rs.subscription());
            }
        } catch (RuntimeException ex) {
            logger.onTransportEvent("RESUBSCRIBE_FAILED", ex.getMessage());
        }
    }

    private void dispatch(RequestReplyMessage message, String destination) {
        if (destination != null && SolaceTopicMatcher.matches(replyAddressProvider.replyTopic(), destination)) {
            Consumer<RequestReplyMessage> l = this.replyListener;
            if (l != null) {
                l.accept(message);
                return;
            }
        }
        for (RequestSubscription rs : requestSubscriptions) {
            if (SolaceTopicMatcher.matches(rs.subscription(), destination)) {
                rs.handler().accept(message);
                return;
            }
        }
        logger.onTransportEvent("UNROUTED_MESSAGE", "destination=" + destination);
    }

    private static RequestReplyMessage toModel(BytesXMLMessage msg) {
        byte[] payload;
        if (msg instanceof BytesMessage bytes) {
            payload = bytes.getData();
        } else if (msg instanceof TextMessage text) {
            String t = text.getText();
            payload = t == null ? new byte[0] : t.getBytes(StandardCharsets.UTF_8);
        } else {
            byte[] attachment = new byte[msg.getAttachmentContentLength()];
            msg.readAttachmentBytes(attachment);
            payload = attachment;
        }

        RequestReplyMessage model = new RequestReplyMessage(payload);
        model.setCorrelationId(msg.getCorrelationId());
        if (msg.getReplyTo() != null) {
            model.setReplyTo(msg.getReplyTo().getName());
        }
        SDTMap sdt = msg.getProperties();
        if (sdt != null) {
            try {
                if (sdt.containsKey(PROP_CONTENT_TYPE)) {
                    model.setContentType(sdt.getString(PROP_CONTENT_TYPE));
                }
                if (Boolean.TRUE.equals(sdt.containsKey(PROP_ERROR) ? sdt.getBoolean(PROP_ERROR) : Boolean.FALSE)) {
                    model.asError(sdt.containsKey(PROP_ERROR_MSG) ? sdt.getString(PROP_ERROR_MSG) : "remote error");
                }
                for (String key : sdt.keySet()) {
                    if (key.startsWith(HEADER_PREFIX)) {
                        model.addHeader(key.substring(HEADER_PREFIX.length()), sdt.getString(key));
                    }
                }
            } catch (com.solacesystems.jcsmp.SDTException ignored) {
                // Malformed metadata: fall back to a plain payload message.
            }
        }
        return model;
    }

    private record RequestSubscription(String subscription, Consumer<RequestReplyMessage> handler) {
    }

    /** Delivers inbound messages (replies and requests) to the router. */
    private final class MessageListener implements XMLMessageListener {
        @Override
        public void onReceive(BytesXMLMessage msg) {
            String destination = msg.getDestination() != null ? msg.getDestination().getName() : null;
            dispatch(toModel(msg), destination);
        }

        @Override
        public void onException(JCSMPException e) {
            logger.onTransportEvent("CONSUMER_EXCEPTION", String.valueOf(e.getMessage()));
        }
    }

    /** Logs async publish outcomes (does not block the publish path). */
    private final class PublishEventHandler implements JCSMPStreamingPublishCorrelatingEventHandler {
        @Override
        public void responseReceivedEx(Object key) {
            // Persisted-publish ack; not used for direct messaging.
        }

        @Override
        public void handleErrorEx(Object key, JCSMPException cause, long timestamp) {
            logger.onTransportEvent("PUBLISH_ERROR", String.valueOf(cause.getMessage()));
        }
    }

    /** Surfaces session lifecycle transitions (reconnect, credential-change disconnects). */
    private final class EventHandler implements SessionEventHandler {
        @Override
        public void handleEvent(SessionEventArgs event) {
            String info = event.getInfo();
            switch (event.getEvent()) {
                case RECONNECTING -> logger.onTransportEvent("RECONNECTING", info);
                case RECONNECTED -> {
                    logger.onTransportEvent("RECONNECTED", info);
                    reapplyAllSubscriptions();
                }
                case DOWN_ERROR -> logger.onTransportEvent("SESSION_DOWN", info);
                default -> logger.onTransportEvent(String.valueOf(event.getEvent()), info);
            }
        }
    }
}
