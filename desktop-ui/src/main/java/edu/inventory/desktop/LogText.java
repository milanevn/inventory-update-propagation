package edu.inventory.desktop;

/** Keeps the log of the window bounded: a demo can run for hours and every event adds lines. */
final class LogText {
    /** Characters kept in the log area; older lines are dropped first. */
    static final int MAX_CHARS = 200_000;

    private LogText() {
    }

    /**
     * How many leading characters of {@code text} to drop so at most {@code max} remain, cut at the start of a line.
     * Zero when {@code text} already fits.
     */
    static int excess(CharSequence text, int max) {
        int over = text.length() - max;
        if (over <= 0) {
            return 0;
        }
        for (int i = over; i < text.length(); i++) {
            if (text.charAt(i - 1) == '\n') {
                return i;
            }
        }
        return text.length();
    }
}
