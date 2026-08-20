package com.example.requestreply.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the request/reply framework, bound from {@code requestreply.*}.
 */
@ConfigurationProperties(prefix = "requestreply")
public class RequestReplyProperties {

    /** Master switch for the auto-configuration. */
    private boolean enabled = true;

    /**
     * Prefix for this instance's reply topic. The framework appends
     * {@code /<hostname>/<uuid>} so replies route back to this exact instance.
     */
    private String replyTopicPrefix = "requestreply/replies";

    /** How often the timeout reaper sweeps for expired requests. */
    private long reaperSweepIntervalMs = 250;

    private final Solace solace = new Solace();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getReplyTopicPrefix() {
        return replyTopicPrefix;
    }

    public void setReplyTopicPrefix(String replyTopicPrefix) {
        this.replyTopicPrefix = replyTopicPrefix;
    }

    public long getReaperSweepIntervalMs() {
        return reaperSweepIntervalMs;
    }

    public void setReaperSweepIntervalMs(long reaperSweepIntervalMs) {
        this.reaperSweepIntervalMs = reaperSweepIntervalMs;
    }

    public Solace getSolace() {
        return solace;
    }

    /** Solace JCSMP connection + reconnect settings. */
    public static class Solace {

        /** Broker host, e.g. {@code tcps://mr-xxxx.messaging.solace.cloud:55443}. */
        private String host = "tcp://localhost:55555";
        private String vpn = "default";
        private String username = "default";
        private String password = "";

        /** Times to retry the initial connect (per host). */
        private int connectRetries = 1;
        /** Times to retry re-establishing a dropped connection before giving up. -1 = forever. */
        private int reconnectRetries = 20;
        /** Wait between reconnect attempts. */
        private int reconnectRetryWaitMs = 3000;
        /**
         * Re-apply topic subscriptions automatically after a reconnect. Essential for
         * recovering the reply subscription after events like a "Changed Credentials"
         * disconnect.
         */
        private boolean reapplySubscriptions = true;

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public String getVpn() {
            return vpn;
        }

        public void setVpn(String vpn) {
            this.vpn = vpn;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public int getConnectRetries() {
            return connectRetries;
        }

        public void setConnectRetries(int connectRetries) {
            this.connectRetries = connectRetries;
        }

        public int getReconnectRetries() {
            return reconnectRetries;
        }

        public void setReconnectRetries(int reconnectRetries) {
            this.reconnectRetries = reconnectRetries;
        }

        public int getReconnectRetryWaitMs() {
            return reconnectRetryWaitMs;
        }

        public void setReconnectRetryWaitMs(int reconnectRetryWaitMs) {
            this.reconnectRetryWaitMs = reconnectRetryWaitMs;
        }

        public boolean isReapplySubscriptions() {
            return reapplySubscriptions;
        }

        public void setReapplySubscriptions(boolean reapplySubscriptions) {
            this.reapplySubscriptions = reapplySubscriptions;
        }
    }
}
