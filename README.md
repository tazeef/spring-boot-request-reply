# Solace Request-Reply Starter

A small Spring Boot framework that layers a **synchronous-style request/reply** pattern
over **Solace PubSub+ (JCSMP)** — the same idea as
[`solacecommunity/spring-cloud-stream-request-reply`](https://github.com/solacecommunity/spring-cloud-stream-request-reply),
rebuilt from scratch with the resilience improvements called out when reviewing that
project.

You send a request to a topic and get back a `CompletableFuture` that completes with the
correlated reply — the framework handles correlation IDs, a per-instance reply topic,
timeouts, reconnects, and error forwarding.

---

## Why this exists (and how it differs from the original)

The community library keeps correlation state **in memory**, which it documents as
"neither fail-safe nor scalable": if the sending instance dies the reply is lost, and a
reply delivered to a *different* instance can't be correlated. This build keeps the
in-memory model **by design choice** but hardens the parts around it, per the review
suggestions:

| Concern | What this framework does |
|---|---|
| Reply reaches the wrong instance | **Hostname + UUID reply topic** (`ReplyAddressProvider`) so the broker routes replies back to the exact sending instance. |
| Leaked futures when no reply comes | **`TimeoutReaper`** sweeps expired requests and fails their futures with `RequestTimeoutException`. |
| Connection drops / broker restarts | **JCSMP auto-reconnect** with configurable retry budget. |
| `CLIENT_CLIENT_DISCONNECT reason(Changed Credentials)` | Session events are logged and **reply subscriptions are re-applied on reconnect** (`reapplySubscriptions` + defensive re-add on the `RECONNECTED` event). |
| Replier failures | **Error forwarding** — a thrown handler exception becomes a `RemoteErrorException` on the requester's future instead of a silent timeout. |
| Swapping the store for a scalable one | Correlation is behind a **`CorrelationStore` interface** — drop in a Redis/Hazelcast implementation to make it fail-safe (see [Making it fail-safe](#making-it-fail-safe)). |

> This began as a review of that library in the context of a Solace UAT log line showing a
> `Changed Credentials` disconnect — hence the explicit credential-change recovery handling.

---

## Architecture

```
        requestReply(topic, payload, timeout)
                     │
        ┌────────────▼─────────────┐         register(correlationId → future)
        │ DefaultRequestReplyService│ ───────────────────────────► CorrelationStore
        └────────────┬─────────────┘                                (InMemory)
                     │ publish(topic, msg)                                ▲
                     ▼                                                    │ remove()
             RequestReplyTransport  ── reply on replyTopic ──► onReply() ─┘
             (SolaceRequestReplyTransport / LoopbackTransport in tests)
                     ▲
        TimeoutReaper┘  fails futures whose deadline passed
```

- **`RequestReplyService`** – requester API (`CompletableFuture`, plus `String`/`byte[]` helpers).
- **`RequestReplyTransport`** – messaging abstraction; `SolaceRequestReplyTransport` is the
  JCSMP implementation, `LoopbackTransport` (test scope) runs the whole flow in-memory.
- **`CorrelationStore` / `InMemoryCorrelationStore`** – pending-request registry.
- **`ReplyAddressProvider`** – computes `<prefix>/<hostname>/<uuid>`.
- **`TimeoutReaper`** – background eviction of expired requests.
- **`ReplierSupport`** – replier helper that correlates + routes responses and forwards errors.
- **`RequestReplyAutoConfiguration`** – wires it all; every bean is `@ConditionalOnMissingBean`.

---

## Usage

### 1. Configure (`application.yml`)

```yaml
requestreply:
  reply-topic-prefix: "acme/replies"
  solace:
    host: "tcps://<your-host>.messaging.solace.cloud:55443"
    vpn: "your-vpn"
    username: "your-user"
    password: "your-pass"
    reconnect-retries: 20
    reconnect-retry-wait-ms: 3000
    reapply-subscriptions: true
```

See `src/main/resources/application-sample.yml` for all keys.

### 2. Requester

```java
@Autowired RequestReplyService requestReply;

CompletableFuture<String> f =
    requestReply.requestReply("acme/orders/price", "SKU-123", Duration.ofSeconds(5));

f.thenAccept(price -> log.info("price = {}", price))
 .exceptionally(err -> { /* RequestTimeoutException or RemoteErrorException */ return null; });
```

### 3. Replier

```java
@Autowired ReplierSupport replierSupport;

@PostConstruct
void register() {
    replierSupport.handle("acme/orders/price", request -> {
        String sku = request.getPayloadAsString();
        return request.newReply().setPayload(price(sku).getBytes());
        // throwing here → forwarded to the requester as RemoteErrorException
    });
}
```

A complete illustrative class is in
`src/main/java/com/example/requestreply/examples/OrderPriceExample.java`.

---

## Failure semantics

| Outcome | Future result |
|---|---|
| Reply received | completes with `RequestReplyMessage` |
| No reply before timeout | `RequestTimeoutException` (via reaper) |
| Replier forwarded an error | `RemoteErrorException` |
| Publish failed | `TransportException` |
| Late/duplicate/wrong-instance reply | ignored, logged via `onReplyUncorrelated` |

---

## Making it fail-safe

The in-memory store is the one intentional limitation carried over from the original.
To make request state survive an instance restart / allow any instance to correlate a
reply, implement `CorrelationStore` against a shared store and register it as a bean —
auto-config will back off automatically:

```java
@Bean
CorrelationStore correlationStore(RedisTemplate<String,String> redis) {
    return new RedisCorrelationStore(redis); // your impl
}
```

Note the `CompletableFuture` still lives in the JVM that created it, so a full HA design
also needs the reply to come back to that instance (the hostname reply topic already does
this) or a way to hand the future off — documented as future work.

---

## Build & test

Requires a JDK (17+). Tests are **pure JUnit 5** with an in-memory `LoopbackTransport`,
so **no Solace broker is needed** to build:

```bash
mvn test
```

> **Toolchain note:** this repo was built and verified on **JDK 26**. Because Spring Boot's
> bundled ASM may not recognize the very newest class-file version at runtime, the library
> targets **Java 21 bytecode** (`maven.compiler.release=21`) and the test suite deliberately
> avoids a live Spring `ApplicationContext`, CGLIB, and Mockito. It exercises the real
> `DefaultRequestReplyService` end-to-end over the loopback transport. Verified:
> `Tests run: 13, Failures: 0, Errors: 0`.

---

## Limitations

- Correlation state is in-memory (see [Making it fail-safe](#making-it-fail-safe)).
- One reply per request (no multi-response streaming/`Flux` — could be added behind the
  same transport).
- Requester and replier must agree on the request topic and payload contract.
