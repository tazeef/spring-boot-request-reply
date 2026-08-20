package com.example.requestreply.api;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * Requester-side API: send a request to a topic and asynchronously receive the
 * correlated reply.
 *
 * <p>All methods are non-blocking and return a {@link CompletableFuture}. Callers
 * that want synchronous semantics can call {@link CompletableFuture#get()} /
 * {@link CompletableFuture#join()} themselves. The returned future completes:
 * <ul>
 *   <li>normally, with the reply message;</li>
 *   <li>exceptionally with {@code RequestTimeoutException} if no reply arrives in time;</li>
 *   <li>exceptionally with {@code RemoteErrorException} if the replier forwards an error.</li>
 * </ul>
 */
public interface RequestReplyService {

    /**
     * Sends {@code request} to {@code requestTopic} and returns a future for the reply.
     * A correlation id and reply-to destination are assigned by the framework if absent.
     *
     * @param requestTopic destination topic for the request
     * @param request      the request message (payload + optional headers)
     * @param timeout      how long to wait before the future fails with a timeout
     */
    CompletableFuture<RequestReplyMessage> requestReply(String requestTopic,
                                                        RequestReplyMessage request,
                                                        Duration timeout);

    /** Convenience overload for raw byte payloads. */
    default CompletableFuture<byte[]> requestReply(String requestTopic, byte[] payload, Duration timeout) {
        return requestReply(requestTopic, RequestReplyMessage.of(payload), timeout)
                .thenApply(RequestReplyMessage::getPayload);
    }

    /** Convenience overload for UTF-8 string payloads. */
    default CompletableFuture<String> requestReply(String requestTopic, String payload, Duration timeout) {
        return requestReply(requestTopic, RequestReplyMessage.of(payload), timeout)
                .thenApply(msg -> {
                    byte[] p = msg.getPayload();
                    return p == null ? null : new String(p, StandardCharsets.UTF_8);
                });
    }
}
