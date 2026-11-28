package ua.edu.transfer.systemtests;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;

/** Scenario results for the comparison report: target/resilience-results.csv (each test class appends). */
final class ResilienceResults {

    private static final Path FILE = Path.of("target", "resilience-results.csv");

    private ResilienceResults() {
    }

    static synchronized void record(String version, String scenario, int transfers, Map<String, Long> statuses,
                                    double settleSeconds, int violations) {
        try {
            if (!Files.exists(FILE)) {
                Files.createDirectories(FILE.getParent());
                Files.writeString(FILE, "version,scenario,transfers,completed,manual_review,action_required,rejected,failed,"
                        + "settle_seconds_after_fault,invariant_violations" + System.lineSeparator());
            }
            String line = String.join(",", version, scenario, String.valueOf(transfers),
                    String.valueOf(statuses.getOrDefault("COMPLETED", 0L)), String.valueOf(statuses.getOrDefault("MANUAL_REVIEW", 0L)),
                    String.valueOf(statuses.getOrDefault("ACTION_REQUIRED", 0L)), String.valueOf(statuses.getOrDefault("REJECTED", 0L)),
                    String.valueOf(statuses.getOrDefault("FAILED", 0L)), String.format(java.util.Locale.ROOT, "%.1f", settleSeconds),
                    String.valueOf(violations)) + System.lineSeparator();
            Files.writeString(FILE, line, StandardOpenOption.APPEND);
        } catch (IOException exception) {
            throw new IllegalStateException(exception);
        }
    }
}
