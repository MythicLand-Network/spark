/*
 * This file is part of spark.
 *
 *  Copyright (c) lucko (Luck) <luck@lucko.me>
 *  Copyright (c) contributors
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package me.lucko.spark.common.sampler;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/** Bounded background stack samples, retained only when a completed tick is slow. */
public final class SlowTickRecorder implements AutoCloseable {
    private static final int SAMPLE_CAPACITY = 4096;
    private static final int INCIDENT_CAPACITY = 256;
    private static final long MAX_FILE_BYTES = 16L * 1024 * 1024;
    private static final int FILE_COUNT = 4;
    private final Thread target;
    private final Path directory;
    private final Consumer<Throwable> errorHandler;
    private final Sample[] samples = new Sample[SAMPLE_CAPACITY];
    private final ArrayBlockingQueue<Object> incidents = new ArrayBlockingQueue<>(INCIDENT_CAPACITY);
    private final AtomicLong dropped = new AtomicLong();
    private final ScheduledExecutorService sampler;
    private final Thread writer;
    private long sampleCount;
    private volatile boolean running = true;
    private volatile boolean samplingFailed;

    public SlowTickRecorder(Thread target, Path directory, int intervalMillis, Consumer<Throwable> errorHandler) {
        if (intervalMillis < 1 || intervalMillis > 100) throw new IllegalArgumentException("slowTickSampleIntervalMillis must be between 1 and 100");
        this.target = target;
        this.directory = directory;
        this.errorHandler = errorHandler;
        this.sampler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "spark-slow-tick-sampler");
            thread.setDaemon(true);
            return thread;
        });
        this.writer = new Thread(this::writeLoop, "spark-slow-tick-writer");
        this.writer.setDaemon(true);
        this.writer.start();
        this.sampler.scheduleWithFixedDelay(this::sample, 0, intervalMillis, TimeUnit.MILLISECONDS);
    }

    private void sample() {
        try {
            long before = System.nanoTime();
            StackTraceElement[] stack = this.target.getStackTrace();
            boolean stackTruncated = stack.length > 128;
            if (stackTruncated) stack = Arrays.copyOf(stack, 128);
            long after = System.nanoTime();
            synchronized (this.samples) {
                this.samples[(int) (this.sampleCount % SAMPLE_CAPACITY)] = new Sample(before, after, stack, stackTruncated);
                this.sampleCount++;
            }
        } catch (Throwable error) {
            this.samplingFailed = true;
            this.sampler.shutdown();
            this.errorHandler.accept(error);
        }
    }

    public void record(int tick, long start, long end, long workEnd, long workNanos,
                       long[] idleRanges, boolean truncated, int players) {
        Incident incident = new Incident(tick, start, end, workEnd, workNanos, idleRanges.clone(), truncated, players, System.currentTimeMillis());
        if (!this.running || !this.incidents.offer(incident)) this.dropped.incrementAndGet();
    }

    public void recordSummary(long elapsedNanos, long[] workNanos, int totalTicks, int players) {
        Summary summary = new Summary(elapsedNanos, workNanos.clone(), totalTicks, players, System.currentTimeMillis());
        if (!this.running || !this.incidents.offer(summary)) this.dropped.incrementAndGet();
    }

    private void writeLoop() {
        while (this.running || !this.incidents.isEmpty()) {
            try {
                Object entry = this.incidents.poll(1, TimeUnit.SECONDS);
                if (entry instanceof Incident) write((Incident) entry);
                if (entry instanceof Summary) writeSummary((Summary) entry);
            } catch (InterruptedException e) {
                if (this.running) this.errorHandler.accept(e);
            } catch (Throwable error) {
                this.errorHandler.accept(error);
            }
        }
    }

    private void write(Incident incident) throws IOException {
        List<Sample> selected = new ArrayList<>();
        boolean overwritten;
        synchronized (this.samples) {
            long first = Math.max(0, this.sampleCount - SAMPLE_CAPACITY);
            Sample oldest = this.sampleCount == first ? null : this.samples[(int) (first % SAMPLE_CAPACITY)];
            overwritten = first > 0 && oldest != null && incident.start < oldest.time;
            for (long i = first; i < this.sampleCount; i++) {
                Sample sample = this.samples[(int) (i % SAMPLE_CAPACITY)];
                if (sample != null && inWorkRange(sample.time, incident.start, incident.end, incident.idleRanges)) selected.add(sample);
            }
        }
        Files.createDirectories(this.directory);
        Path file = this.directory.resolve("slow-ticks.log");
        if (Files.exists(file) && Files.size(file) >= MAX_FILE_BYTES) rotate();
        try (BufferedWriter out = Files.newBufferedWriter(file, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            out.write("tick=" + incident.tick + " time=" + Instant.ofEpochMilli(incident.epochMillis)
                    + " work_ms=" + (incident.workNanos / 1000000.0) + " players=" + incident.players
                    + " main_ms=" + ((incident.workEnd - incident.start) / 1000000.0)
                    + " wall_ms=" + ((incident.end - incident.start) / 1000000.0)
                    + " samples=" + selected.size() + " ranges_truncated=" + incident.truncated
                    + " samples_overwritten=" + overwritten + " sampling_failed=" + this.samplingFailed
                    + " dropped=" + this.dropped.get());
            out.newLine();
            for (int i = 0; i + 1 < incident.idleRanges.length; i += 2) {
                out.write("  idle_start_ms=" + ((incident.idleRanges[i] - incident.start) / 1000000.0)
                        + " idle_end_ms=" + ((incident.idleRanges[i + 1] - incident.start) / 1000000.0));
                out.newLine();
            }
            for (Sample sample : selected) {
                out.write("  sample_offset_ms=" + ((sample.time - incident.start) / 1000000.0)
                        + " capture_ms=" + ((sample.after - sample.before) / 1000000.0)
                        + " boundary_uncertain=" + crossesBoundary(sample.before, sample.after, incident.start, incident.end, incident.idleRanges)
                        + " stack_truncated=" + sample.truncated);
                out.newLine();
                for (StackTraceElement frame : sample.stack) {
                    out.write("    " + frame);
                    out.newLine();
                }
            }
            out.newLine();
        }
    }

    static boolean inWorkRange(long time, long start, long end, long[] idleRanges) {
        if (time < start || time > end) return false;
        for (int i = 0; i + 1 < idleRanges.length; i += 2) {
            if (time >= idleRanges[i] && time < idleRanges[i + 1]) return false;
        }
        return true;
    }

    static boolean crossesBoundary(long before, long after, long start, long end, long[] idleRanges) {
        if (before < start || after > end) return true;
        for (int i = 0; i + 1 < idleRanges.length; i += 2) {
            if (before < idleRanges[i + 1] && after > idleRanges[i]) return true;
        }
        return false;
    }

    private void rotate() throws IOException {
        for (int i = FILE_COUNT - 1; i >= 1; i--) {
            Path source = this.directory.resolve(i == 1 ? "slow-ticks.log" : "slow-ticks." + (i - 1) + ".log");
            if (Files.exists(source)) Files.move(source, this.directory.resolve("slow-ticks." + i + ".log"), StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void writeSummary(Summary summary) throws IOException {
        long[] values = summary.workNanos;
        Arrays.sort(values);
        if (values.length == 0) return;
        int over20 = 0, over30 = 0, over40 = 0, over50 = 0;
        for (long value : values) {
            if (value > 20000000L) over20++;
            if (value > 30000000L) over30++;
            if (value > 40000000L) over40++;
            if (value > 50000000L) over50++;
        }
        Files.createDirectories(this.directory);
        Path file = this.directory.resolve("slow-ticks.log");
        if (Files.exists(file) && Files.size(file) >= MAX_FILE_BYTES) rotate();
        try (BufferedWriter out = Files.newBufferedWriter(file, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            out.write("summary time=" + Instant.ofEpochMilli(summary.epochMillis) + " interval_seconds=" + (summary.elapsedNanos / 1000000000.0)
                    + " ticks=" + summary.totalTicks + " tps=" + (summary.totalTicks * 1000000000.0 / summary.elapsedNanos)
                    + " players=" + summary.players + " median_ms=" + percentile(values, 0.5) / 1000000.0
                    + " p95_ms=" + percentile(values, 0.95) / 1000000.0 + " p99_ms=" + percentile(values, 0.99) / 1000000.0
                    + " max_ms=" + values[values.length - 1] / 1000000.0 + " over20=" + over20 + " over30=" + over30
                    + " over40=" + over40 + " over50=" + over50 + " truncated=" + (summary.totalTicks > values.length)
                    + " dropped=" + this.dropped.get());
            out.newLine();
            out.newLine();
        }
    }

    private static long percentile(long[] sorted, double percentile) {
        return sorted[Math.max(0, (int) Math.ceil(percentile * sorted.length) - 1)];
    }

    @Override public void close() {
        this.running = false;
        this.sampler.shutdownNow();
        try {
            this.writer.join(2000);
            if (this.writer.isAlive()) this.errorHandler.accept(new IllegalStateException("Slow tick writer did not stop within two seconds"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class Sample {
        final long time;
        final long before, after;
        final StackTraceElement[] stack;
        final boolean truncated;
        Sample(long before, long after, StackTraceElement[] stack, boolean truncated) {
            this.before = before; this.after = after; this.time = before + (after - before) / 2;
            this.stack = stack; this.truncated = truncated;
        }
    }

    private static final class Incident {
        final int tick, players;
        final long start, end, workEnd, workNanos, epochMillis;
        final long[] idleRanges;
        final boolean truncated;
        Incident(int tick, long start, long end, long workEnd, long workNanos, long[] idleRanges,
                 boolean truncated, int players, long epochMillis) {
            this.tick = tick; this.start = start; this.end = end; this.workEnd = workEnd;
            this.workNanos = workNanos; this.idleRanges = idleRanges; this.truncated = truncated;
            this.players = players; this.epochMillis = epochMillis;
        }
    }

    private static final class Summary {
        final long elapsedNanos, epochMillis;
        final long[] workNanos;
        final int totalTicks, players;
        Summary(long elapsedNanos, long[] workNanos, int totalTicks, int players, long epochMillis) {
            this.elapsedNanos = elapsedNanos; this.workNanos = workNanos; this.totalTicks = totalTicks;
            this.players = players; this.epochMillis = epochMillis;
        }
    }
}
