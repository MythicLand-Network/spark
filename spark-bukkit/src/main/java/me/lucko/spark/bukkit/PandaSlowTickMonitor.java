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
package me.lucko.spark.bukkit;

import me.lucko.spark.common.sampler.SlowTickRecorder;
import org.bukkit.event.Event;
import org.bukkit.event.EventPriority;
import org.bukkit.event.HandlerList;
import org.bukkit.event.Listener;
import org.bukkit.plugin.EventExecutor;

import java.lang.reflect.Method;
import java.util.logging.Level;

/** Connects the optional PandaSpigot tick boundaries to the background recorder. */
final class PandaSlowTickMonitor implements Listener, AutoCloseable {
    private final BukkitSparkPlugin plugin;
    private final SlowTickRecorder recorder;
    private final Method tick, start, end, workEnd, work, idle, truncated;
    private final Method summaryElapsed, summaryWork, summaryCount;

    @SuppressWarnings("unchecked")
    PandaSlowTickMonitor(BukkitSparkPlugin plugin, int intervalMillis) throws ReflectiveOperationException {
        this.plugin = plugin;
        Class<?> type = Class.forName("com.hpfxd.pandaspigot.event.server.SlowTickEvent");
        this.tick = type.getMethod("getTick");
        this.start = type.getMethod("getStartNanos");
        this.end = type.getMethod("getEndNanos");
        this.workEnd = type.getMethod("getWorkEndNanos");
        this.work = type.getMethod("getWorkNanos");
        this.idle = type.getMethod("getIdleRanges");
        this.truncated = type.getMethod("isRangesTruncated");
        Class<?> summaryType = Class.forName("com.hpfxd.pandaspigot.event.server.TickSummaryEvent");
        this.summaryElapsed = summaryType.getMethod("getElapsedNanos");
        this.summaryWork = summaryType.getMethod("getWorkNanos");
        this.summaryCount = summaryType.getMethod("getTotalTicks");
        this.recorder = new SlowTickRecorder(Thread.currentThread(), plugin.getPluginDirectory().resolve("slow-ticks"), intervalMillis,
                error -> plugin.getLogger().log(Level.WARNING, "Slow tick recorder failed", error));
        EventExecutor executor = (listener, event) -> record(event);
        try {
            plugin.getServer().getPluginManager().registerEvent((Class<? extends Event>) type, this, EventPriority.MONITOR, executor, plugin);
            plugin.getServer().getPluginManager().registerEvent((Class<? extends Event>) summaryType, this,
                    EventPriority.MONITOR, (listener, event) -> recordSummary(event), plugin);
        } catch (RuntimeException e) {
            HandlerList.unregisterAll(this);
            this.recorder.close();
            throw e;
        }
    }

    private void recordSummary(Event event) {
        try {
            this.recorder.recordSummary((Long) this.summaryElapsed.invoke(event), (long[]) this.summaryWork.invoke(event),
                    (Integer) this.summaryCount.invoke(event), this.plugin.getServer().getOnlinePlayers().size());
        } catch (ReflectiveOperationException | RuntimeException e) {
            this.plugin.getLogger().log(Level.WARNING, "Unable to record tick summary", e);
        }
    }

    private void record(Event event) {
        try {
            this.recorder.record((Integer) this.tick.invoke(event), (Long) this.start.invoke(event),
                    (Long) this.end.invoke(event), (Long) this.workEnd.invoke(event), (Long) this.work.invoke(event),
                    (long[]) this.idle.invoke(event), (Boolean) this.truncated.invoke(event),
                    this.plugin.getServer().getOnlinePlayers().size());
        } catch (ReflectiveOperationException | RuntimeException e) {
            this.plugin.getLogger().log(Level.WARNING, "Unable to record slow tick", e);
        }
    }

    @Override public void close() {
        HandlerList.unregisterAll(this);
        this.recorder.close();
    }
}
