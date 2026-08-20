package com.example.requestreply.core;

import com.example.requestreply.api.ReplierSupport;
import com.example.requestreply.api.RequestReplyMessage;
import com.example.requestreply.exception.RemoteErrorException;
import com.example.requestreply.exception.RequestTimeoutException;
import com.example.requestreply.support.LoopbackTransport;
import com.example.requestreply.support.NoOpLogger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RequestReplyServiceTest {

    private static final String REQUEST_TOPIC = "acme/orders/price";
    private static final String REPLY_TOPIC = "acme/replies/test-host/abcd1234";

    private LoopbackTransport transport;
    private DefaultRequestReplyService service;
    private ReplierSupport replier;

    @BeforeEach
    void setUp() {
        transport = new LoopbackTransport(REPLY_TOPIC);
        NoOpLogger logger = new NoOpLogger();
        CorrelationStore store = new InMemoryCorrelationStore();
        ReplyAddressProvider addr = new ReplyAddressProvider("acme/replies", "test-host", "abcd1234");
        TimeoutReaper reaper = new TimeoutReaper(store, logger, 25);
        service = new DefaultRequestReplyService(transport, store, addr, logger, reaper);
        replier = new ReplierSupport(transport, logger);
        service.start();
    }

    @AfterEach
    void tearDown() {
        service.close();
    }

    @Test
    void completesWithCorrelatedReply() throws Exception {
        replier.handle(REQUEST_TOPIC, req ->
                req.newReply().setPayload(req.getPayloadAsString().toUpperCase(Locale.ROOT).getBytes()));

        String reply = service.requestReply(REQUEST_TOPIC, "hello", Duration.ofSeconds(5))
                .get(5, TimeUnit.SECONDS);

        assertEquals("HELLO", reply);
    }

    @Test
    void assignsCorrelationIdAndReplyTopic() {
        List<String> seenReplyTo = new ArrayList<>();
        List<String> seenCorrelation = new ArrayList<>();
        replier.handle(REQUEST_TOPIC, req -> {
            seenReplyTo.add(req.getReplyTo());
            seenCorrelation.add(req.getCorrelationId());
            return req.newReply().setPayload("ok".getBytes());
        });

        service.requestReply(REQUEST_TOPIC, "ping", Duration.ofSeconds(5)).join();

        assertEquals(1, seenReplyTo.size());
        assertEquals(REPLY_TOPIC, seenReplyTo.get(0));
        assertTrue(seenCorrelation.get(0) != null && !seenCorrelation.get(0).isBlank());
    }

    @Test
    void timesOutWhenNoReply() {
        transport.dropRequests = true;

        CompletableFuture<String> future =
                service.requestReply(REQUEST_TOPIC, "hello", Duration.ofMillis(150));

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> future.get(3, TimeUnit.SECONDS));
        assertInstanceOf(RequestTimeoutException.class, ex.getCause());
    }

    @Test
    void forwardsRemoteError() {
        replier.handle(REQUEST_TOPIC, req -> {
            throw new IllegalStateException("boom");
        });

        CompletableFuture<String> future =
                service.requestReply(REQUEST_TOPIC, "hello", Duration.ofSeconds(5));

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> future.get(3, TimeUnit.SECONDS));
        RemoteErrorException cause = assertInstanceOf(RemoteErrorException.class, ex.getCause());
        assertTrue(cause.getMessage().contains("boom"));
    }

    @Test
    void correlatesConcurrentRequestsIndependently() throws Exception {
        // Echo the payload; each request must get back exactly its own value.
        replier.handle(REQUEST_TOPIC, req -> req.newReply().setPayload(req.getPayload()));

        int n = 100;
        List<CompletableFuture<String>> futures = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            futures.add(service.requestReply(REQUEST_TOPIC, "req-" + i, Duration.ofSeconds(10)));
        }
        for (int i = 0; i < n; i++) {
            assertEquals("req-" + i, futures.get(i).get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectsInvalidArguments() {
        assertThrows(ExecutionException.class,
                () -> service.requestReply("", "x", Duration.ofSeconds(1)).get(1, TimeUnit.SECONDS));
        assertThrows(ExecutionException.class,
                () -> service.requestReply(REQUEST_TOPIC, "x", Duration.ZERO).get(1, TimeUnit.SECONDS));
    }

    @Test
    void futureUnaffectedByUnrelatedReply() {
        // A reply with an unknown correlation id must not complete or corrupt anything.
        service.onReply(new RequestReplyMessage("stray".getBytes()).setCorrelationId("no-such-id"));
        // No exception, nothing pending to complete — reaching here is the assertion.
        assertThrows(TimeoutException.class, () -> {
            transport.dropRequests = true;
            service.requestReply(REQUEST_TOPIC, "x", Duration.ofSeconds(30)).get(50, TimeUnit.MILLISECONDS);
        });
    }
}
