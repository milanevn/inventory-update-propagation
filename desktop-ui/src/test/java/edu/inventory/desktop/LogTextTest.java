package edu.inventory.desktop;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class LogTextTest {

    @Test void textThatFitsKeepsEverything() {
        assertEquals(0, LogText.excess("a\nb\n", 4));
        assertEquals(0, LogText.excess("", 10));
    }

    @Test void dropsWholeOldestLinesUntilTheRestFits() {
        String text = "line1\nline2\nline3\n";
        // 18 chars, max 12: drop at least 6, and only whole lines, so exactly "line1\n".
        assertEquals(6, LogText.excess(text, 12));
        // max 11: dropping "line1\n" leaves 12 > 11, so "line2\n" goes too.
        assertEquals(12, LogText.excess(text, 11));
    }

    @Test void aSingleLineLongerThanTheLimitIsDroppedWhole() {
        assertEquals(10, LogText.excess("0123456789", 4));
    }
}
