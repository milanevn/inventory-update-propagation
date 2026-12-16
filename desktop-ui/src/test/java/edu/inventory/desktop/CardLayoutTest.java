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

    @Test void s1PrimaryWithS2DownFeedsS4Itself() {
        assertEquals(Map.of("S1", new Cell(0, 0), "S2", new Cell(2, 0), "S3", new Cell(2, 1), "S4", new Cell(2, 2)),
                ClusterLogic.cardLayout(NODES, "S1", Map.of("S2", "S1", "S3", "S1", "S4", "S1")));
    }

    @Test void s3PrimaryKeepsS4NextToS2() {
        assertEquals(Map.of("S3", new Cell(0, 0), "S1", new Cell(2, 0), "S2", new Cell(2, 1), "S4", new Cell(4, 1)),
                ClusterLogic.cardLayout(NODES, "S3", Map.of("S1", "S3", "S2", "S3", "S4", "S2")));
    }
}
