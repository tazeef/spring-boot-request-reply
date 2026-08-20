package com.example.requestreply.core;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplyAddressProviderTest {

    @Test
    void buildsHostAndUuidScopedTopic() {
        ReplyAddressProvider p = new ReplyAddressProvider("acme/replies", "my-host", "deadbeef");
        assertEquals("acme/replies/my-host/deadbeef", p.replyTopic());
    }

    @Test
    void sanitizesReservedCharactersInHostname() {
        ReplyAddressProvider p = new ReplyAddressProvider("acme/replies", "weird/host*name", "id1");
        assertEquals("acme/replies/weird-host-name/id1", p.replyTopic());
    }

    @Test
    void trimsSlashesAndDefaultsBlankPrefix() {
        assertEquals("x/y/host/id", new ReplyAddressProvider("/x/y/", "host", "id").replyTopic());
        assertTrue(new ReplyAddressProvider("  ", "host", "id").replyTopic()
                .startsWith("requestreply/replies/"));
    }
}
