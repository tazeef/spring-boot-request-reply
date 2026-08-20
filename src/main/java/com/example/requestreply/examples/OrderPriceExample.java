package com.example.requestreply.examples;

import com.example.requestreply.api.ReplierSupport;
import com.example.requestreply.api.RequestReplyMessage;
import com.example.requestreply.api.RequestReplyService;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * Illustrative (non-wired) usage of the framework. In a real app the two beans below
 * are injected by Spring; here they are constructor parameters to keep the example
 * free of a running broker.
 */
public class OrderPriceExample {

    private final RequestReplyService requestReply;
    private final ReplierSupport replierSupport;

    public OrderPriceExample(RequestReplyService requestReply, ReplierSupport replierSupport) {
        this.requestReply = requestReply;
        this.replierSupport = replierSupport;
    }

    /** Requester side: ask for a price and get a future for the correlated reply. */
    public CompletableFuture<String> askPrice(String sku) {
        return requestReply.requestReply("acme/orders/price", sku, Duration.ofSeconds(5));
    }

    /** Requester side, synchronous style: block on the future with your own timeout handling. */
    public String askPriceBlocking(String sku) {
        return requestReply.requestReply("acme/orders/price", sku, Duration.ofSeconds(5)).join();
    }

    /** Replier side: register once at startup; replies are correlated + routed automatically. */
    public void registerPricingReplier() {
        replierSupport.handle("acme/orders/price", request -> {
            String sku = request.getPayloadAsString();
            String price = lookupPrice(sku); // your business logic
            return request.newReply().setPayload(price.getBytes());
            // Throwing here would be forwarded to the requester as a RemoteErrorException.
        });
    }

    private String lookupPrice(String sku) {
        return "{\"sku\":\"" + sku + "\",\"price\":42.00}";
    }

    /** Example of consuming the raw message (headers, content-type) rather than just bytes. */
    public CompletableFuture<RequestReplyMessage> askPriceWithHeaders(String sku) {
        RequestReplyMessage request = RequestReplyMessage.of(sku)
                .setContentType("text/plain")
                .addHeader("tenant", "acme");
        return requestReply.requestReply("acme/orders/price", request, Duration.ofSeconds(5));
    }
}
