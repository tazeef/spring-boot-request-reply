package com.example.requestreply.transport;

/**
 * Minimal Solace SMF topic matcher supporting the two wildcards used in
 * subscriptions: {@code *} (exactly one level) and {@code >} (one or more trailing
 * levels, only valid as the last character). Used to dispatch inbound messages to the
 * right request handler when subscriptions contain wildcards.
 */
public final class SolaceTopicMatcher {

    private SolaceTopicMatcher() {
    }

    public static boolean matches(String subscription, String topic) {
        if (subscription == null || topic == null) {
            return false;
        }
        if (subscription.equals(topic)) {
            return true;
        }

        String[] sub = subscription.split("/", -1);
        String[] top = topic.split("/", -1);

        for (int i = 0; i < sub.length; i++) {
            String level = sub[i];
            if (level.equals(">")) {
                // Multi-level wildcard: matches this and all remaining levels (must have >=1).
                return i < top.length;
            }
            if (i >= top.length) {
                return false;
            }
            if (level.equals("*")) {
                continue; // single-level wildcard matches any one level
            }
            if (!level.equals(top[i])) {
                return false;
            }
        }
        // All subscription levels consumed: match only if topic had exactly as many.
        return sub.length == top.length;
    }
}
