package com.example.requestreply.core;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.UUID;

/**
 * Computes this instance's unique reply topic:
 * <pre>{@code <prefix>/<hostname>/<shortUuid>}</pre>
 *
 * <p>Embedding the hostname (and a per-process UUID) guarantees the broker delivers
 * replies back to the exact instance that issued the request — the routing half of
 * the in-memory-correlation strategy. Two instances on the same host never collide
 * because of the UUID suffix.
 */
public class ReplyAddressProvider {

    private final String replyTopic;

    public ReplyAddressProvider(String prefix) {
        this(prefix, resolveHostname(), shortUuid());
    }

    public ReplyAddressProvider(String prefix, String hostname, String uniqueSuffix) {
        String cleanPrefix = (prefix == null || prefix.isBlank()) ? "requestreply/replies" : trimSlashes(prefix);
        this.replyTopic = cleanPrefix + "/" + sanitize(hostname) + "/" + uniqueSuffix;
    }

    public String replyTopic() {
        return replyTopic;
    }

    private static String resolveHostname() {
        // Prefer an explicit override so containers with unhelpful hostnames can be tuned.
        String env = System.getenv("HOSTNAME");
        if (env != null && !env.isBlank()) {
            return env;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }

    private static String shortUuid() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    private static String sanitize(String s) {
        if (s == null || s.isBlank()) {
            return "unknown-host";
        }
        // Solace topic levels must not contain '/', '>', or '*'.
        return s.replaceAll("[/>*\\s]", "-");
    }

    private static String trimSlashes(String s) {
        return s.replaceAll("^/+", "").replaceAll("/+$", "");
    }
}
