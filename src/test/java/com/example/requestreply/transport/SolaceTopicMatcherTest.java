package com.example.requestreply.transport;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SolaceTopicMatcherTest {

    @Test
    void exactMatch() {
        assertTrue(SolaceTopicMatcher.matches("a/b/c", "a/b/c"));
        assertFalse(SolaceTopicMatcher.matches("a/b/c", "a/b/d"));
        assertFalse(SolaceTopicMatcher.matches("a/b", "a/b/c"));
    }

    @Test
    void singleLevelWildcard() {
        assertTrue(SolaceTopicMatcher.matches("a/*/c", "a/x/c"));
        assertFalse(SolaceTopicMatcher.matches("a/*/c", "a/x/y/c"));
        assertFalse(SolaceTopicMatcher.matches("a/*", "a/x/y"));
    }

    @Test
    void multiLevelWildcard() {
        assertTrue(SolaceTopicMatcher.matches("a/>", "a/b"));
        assertTrue(SolaceTopicMatcher.matches("a/>", "a/b/c/d"));
        assertFalse(SolaceTopicMatcher.matches("a/>", "a"));
        assertTrue(SolaceTopicMatcher.matches("acme/replies/>", "acme/replies/host1/uuid"));
    }
}
