package util;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

public class TimeMetric {

    private final Queue<Long> samples = new ConcurrentLinkedQueue<>();

    public void record(long startNs, long endNs) {
        recordDuration(endNs - startNs);
    }

    public void recordDuration(long durationNs) {
        if (durationNs < 0) {
            return;
        }
        samples.offer(durationNs);
    }

    public String summary(String name) {
        List<Long> sorted = new ArrayList<>(samples);

        if (sorted.isEmpty()) {
            return String.format(Locale.US, "CONSUMER_TIMING_%s samples=0", name);
        }
        Collections.sort(sorted);
        long totalNs = 0;
        for (long ns : sorted) {
            totalNs += ns;
        }

        int n = sorted.size();
        double meanMs = totalNs / (double) n / 1_000_000.0;
        double p95Ms = percentile(sorted, 0.95) / 1_000_000.0;
        double p99Ms = percentile(sorted, 0.99) / 1_000_000.0;

        return String.format(Locale.US, "CONSUMER_TIMING_%s samples=%d mean=%.4f ms "
                        + "p95=%.4f ms p99=%.4f ms", name, n, meanMs, p95Ms, p99Ms);
    }

    private static long percentile(List<Long> sorted, double p) {
        int index = (int) Math.ceil(p * sorted.size()) - 1;
        index = Math.max(0, Math.min(index, sorted.size() - 1));
        return sorted.get(index);
    }
}