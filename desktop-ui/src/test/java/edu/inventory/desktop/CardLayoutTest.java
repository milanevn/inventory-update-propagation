package edu.inventory.desktop;

import edu.inventory.desktop.ClusterLogic.Cell;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CardLayoutTest {
    private static final List<String> NODES = List.of("S1", "S2", "S3", "S4");

    @Test void withoutPrimaryKeepsTheDesignLayout() {
        assertEquals(Map.of("S1", new Cell(0, 0), "S2", new Cell(2, 0), "S3", new Cell(2, 1), "S4", new Cell(4, 0)),
                ClusterLogic.cardLayout(NODES, "", Map.of()));
    }

    @Test void s1PrimaryFeedsS2AndS3AndS4SitsNextToS2() {
        assertEquals(Map.of("S1", new Cell(0, 0), "S2", new Cell(2, 0), "S3", new Cell(2, 1), "S4", new Cell(4, 0)),
                ClusterLogic.cardLayout(NODES, "S1", Map.of("S2", "S1", "S3", "S1", "S4", "S2")));
    }

    /** After promoting S2 every arrow starts at S2, the old primary S1 included (it is fed "ngay" when back). */
    @Test void s2PrimaryMovesToTheLeftAndFeedsTheOtherThree() {
        assertEquals(Map.of("S2", new Cell(0, 0), "S1", new Cell(2, 0), "S3", new Cell(2, 1), "S4", new Cell(2, 2)),
                ClusterLogic.cardLayout(NODES, "S2", Map.of("S1", "S2", "S3", "S2", "S4", "S2")));
    }

    @Test void aNodeWithNoIncomingStreamTakesAFreeRowOnTheRight() {
        assertEquals(Map.of("S2", new Cell(0, 0), "S3", new Cell(2, 0), "S4", new Cell(2, 1), "S1", new Cell(4, 0)),
                ClusterLogic.cardLayout(NODES, "S2", Map.of("S3", "S2", "S4", "S2")));
    }

    /** Design section 4: S4's source is fixed for the epoch; S2 down in epoch 1 means S4 waits, not "S1 feeds S4". */
    @Test void s4SourceIsS2InEpochOneEvenWhenS2IsDown() {
        assertEquals("S2", ClusterLogic.s4Source("S1", true));
    }

    @Test void s4SourceIsS2WhenS2IsThePrimary() {
        assertEquals("S2", ClusterLogic.s4Source("S2", false));
    }

    /** Decided at promote time (S2 if it was up, else the new primary) and not in GetStatus: unknown. */
    @Test void s4SourceIsUnknownInLaterEpochsWithAnotherPrimary() {
        assertEquals("", ClusterLogic.s4Source("S3", false));
        assertEquals("", ClusterLogic.s4Source("S1", false));
    }

    @Test void s4HasNoSourceWithoutPrimaryOrWhenItIsThePrimary() {
        assertEquals("", ClusterLogic.s4Source("", true));
        assertEquals("", ClusterLogic.s4Source("S4", false));
    }

    @Test void s4WithUnknownSourceTakesAFreeRowWithoutArrowFromAnotherCard() {
        assertEquals(Map.of("S3", new Cell(0, 0), "S1", new Cell(2, 0), "S2", new Cell(2, 1), "S4", new Cell(4, 0)),
                ClusterLogic.cardLayout(NODES, "S3", Map.of("S1", "S3", "S2", "S3")));
    }

    @Test void s3PrimaryKeepsS4NextToS2() {
        assertEquals(Map.of("S3", new Cell(0, 0), "S1", new Cell(2, 0), "S2", new Cell(2, 1), "S4", new Cell(4, 1)),
                ClusterLogic.cardLayout(NODES, "S3", Map.of("S1", "S3", "S2", "S3", "S4", "S2")));
    }
}
