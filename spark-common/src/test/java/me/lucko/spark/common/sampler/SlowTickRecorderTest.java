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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.RandomAccessFile;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class SlowTickRecorderTest {
    @Test
    void excludesIdleBetweenSeparateWorkSegments() {
        long[] idle = {12, 35};
        assertTrue(SlowTickRecorder.inWorkRange(5, 0, 48, idle));
        assertFalse(SlowTickRecorder.inWorkRange(20, 0, 48, idle));
        assertTrue(SlowTickRecorder.inWorkRange(40, 0, 48, idle));
        assertFalse(SlowTickRecorder.inWorkRange(49, 0, 48, idle));
        assertFalse(SlowTickRecorder.crossesBoundary(2, 10, 0, 48, idle));
        assertTrue(SlowTickRecorder.crossesBoundary(10, 15, 0, 48, idle));
        assertTrue(SlowTickRecorder.crossesBoundary(10, 40, 0, 48, idle));
    }

    @Test
    void asynchronouslyPersistsSlowTickSamples(@TempDir Path directory) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        long start = System.nanoTime();
        try (SlowTickRecorder recorder = new SlowTickRecorder(Thread.currentThread(), directory, 2, failure::set)) {
            Thread.sleep(100);
            long end = System.nanoTime();
            recorder.record(123, start, end, end, 25000000,
                    new long[]{start + 30000000L, start + 60000000L}, false, 12);
        }
        assertNull(failure.get());
        String contents = new String(Files.readAllBytes(directory.resolve("slow-ticks.log")), StandardCharsets.UTF_8);
        assertTrue(contents.contains("tick=123"));
        assertTrue(contents.contains("players=12"));
        assertTrue(contents.contains("idle_start_ms=30.0 idle_end_ms=60.0"));
        assertTrue(contents.contains("sample_offset_ms="));
        assertTrue(contents.contains("SlowTickRecorderTest"));
    }

    @Test
    void rotatesOnlyItsOwnLogsWhenSizeLimitIsReached(@TempDir Path directory) throws Exception {
        Path current = directory.resolve("slow-ticks.log");
        Path unrelated = directory.resolve("other.log");
        Files.write(unrelated, new byte[]{1});
        try (RandomAccessFile file = new RandomAccessFile(current.toFile(), "rw")) {
            file.setLength(16L * 1024 * 1024);
        }
        AtomicReference<Throwable> failure = new AtomicReference<>();
        long start = System.nanoTime();
        try (SlowTickRecorder recorder = new SlowTickRecorder(Thread.currentThread(), directory, 2, failure::set)) {
            Thread.sleep(30);
            long end = System.nanoTime();
            recorder.record(456, start, end, end, 25000000, new long[0], false, 0);
        }
        assertNull(failure.get());
        assertEquals(16L * 1024 * 1024, Files.size(directory.resolve("slow-ticks.1.log")));
        assertTrue(new String(Files.readAllBytes(current), StandardCharsets.UTF_8).contains("tick=456"));
        assertArrayEquals(new byte[]{1}, Files.readAllBytes(unrelated));
    }

    @Test
    void writesPercentilesAndExactSlowTickCounts(@TempDir Path directory) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (SlowTickRecorder recorder = new SlowTickRecorder(Thread.currentThread(), directory, 4, failure::set)) {
            recorder.recordSummary(60000000000L, new long[]{1000000L, 21000000L, 31000000L, 51000000L}, 4, 40);
        }
        assertNull(failure.get());
        String contents = new String(Files.readAllBytes(directory.resolve("slow-ticks.log")), StandardCharsets.UTF_8);
        assertTrue(contents.contains("players=40"));
        assertTrue(contents.contains("median_ms=21.0 p95_ms=51.0 p99_ms=51.0 max_ms=51.0"));
        assertTrue(contents.contains("over20=3 over30=2 over40=1 over50=1"));
        assertTrue(contents.contains("truncated=false"));
    }
}
