package edu.inventory.node.core;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EventsCommittedTest {

    @Test void carriesTheLastCommittedSeq() {
        assertEquals(5, new EventsCommitted(5).lastSeq());
        assertThrows(IllegalArgumentException.class, () -> new EventsCommitted(0));
    }
}
