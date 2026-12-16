package edu.inventory.desktop;

import javafx.application.Application;

/**
 * Entry point. It does not extend {@code Application}: JavaFX run from the classpath refuses to start from a main
 * class that does, because it expects a module path.
 */
public final class Launcher {
    private Launcher() { }

    public static void main(String[] args) {
        try {
            UiConfig.from(System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.exit(2);
        }
        Application.launch(DesktopApp.class, args);
    }
}
