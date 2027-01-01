package me.fleoxxzy.FPAntiFreeCam;

import org.bukkit.Bukkit;
import org.bukkit.World;
import org.bukkit.entity.Player;
import org.bukkit.plugin.Plugin;
import org.bukkit.scheduler.BukkitTask;

import java.util.Collection;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Paper / Spigot chunk refresh scheduler.
 *
 * <p>Review C1b/C1c: one queue per player, drained round-robin on the main
 * thread, so one player's big refresh (join, reload, teleport) can't starve
 * everyone else. Each tick sends at most performance.max-chunks-per-tick in
 * total, at most performance.max-chunks-per-player-per-tick per player, and
 * stops after a 2 ms time budget. Targeted column resends (reveals,
 * protection changes) go to a priority queue that is drained first.
 */
public final class PaperScheduler {

    /** Main-thread time one drain may spend sending chunks. */
    private static final long DRAIN_BUDGET_NANOS = 2_000_000L;
    /** Normal (ring) tasks a player may have queued; far-away extras are dropped on the next refresh. */
    private static final int  MAX_QUEUED_PER_PLAYER = 4096;

    private final Plugin              plugin;
    private final PlayerChunkSender   sender;
    private volatile int              maxPerTick          = 40;
    private volatile int              maxPerPlayerPerTick = 8;
    private final Map<UUID, Long>     lastRefreshTime = new ConcurrentHashMap<>();
    private final Map<UUID, PlayerQueue> queues       = new ConcurrentHashMap<>();
    /** Players with queued work, in round-robin order. Each id appears at most once. */
    private final Queue<UUID>         active          = new ConcurrentLinkedQueue<>();
    private       BukkitTask          drainTask;

    private static final class PlayerQueue {
        final Queue<ChunkTask> priority = new ConcurrentLinkedQueue<>();
        final Queue<ChunkTask> normal   = new ConcurrentLinkedQueue<>();
        /** Chunks already queued (either queue), so overlapping requests don't re-send the same chunk. */
        final Set<TaskKey>     pending  = ConcurrentHashMap.newKeySet();
        /** True while the id is in the active ring. */
        final java.util.concurrent.atomic.AtomicBoolean listed = new java.util.concurrent.atomic.AtomicBoolean();

        boolean isEmpty() { return priority.isEmpty() && normal.isEmpty(); }
        ChunkTask poll() {
            ChunkTask t = priority.poll();
            return t != null ? t : normal.poll();
        }
    }

    public PaperScheduler(Plugin plugin) {
        this.plugin = plugin;
        this.sender = new PlayerChunkSender(plugin);
        loadSettings();
        startDrainTask();
    }

    public void loadSettings() {
        maxPerTick = Math.max(1, Math.min(500,
                plugin.getConfig().getInt("performance.max-chunks-per-tick", 40)));
        maxPerPlayerPerTick = Math.max(1, Math.min(64,
                plugin.getConfig().getInt("performance.max-chunks-per-player-per-tick", 8)));
    }

    // ── Public API ────────────────────────────────────────────────────────

    public void refreshChunks(Player player, int radiusChunks) {
        // BUGFIX: no longer drops requests within 50 ms of the last one -
        // see FoliaScheduler#refreshChunks. The pending set skips duplicates.
        UUID id  = player.getUniqueId();
        long now = System.currentTimeMillis();

        World world = player.getWorld();
        if (world == null) return;

        int px = player.getLocation().getBlockX() >> 4;
        int pz = player.getLocation().getBlockZ() >> 4;

        PlayerQueue q = queueFor(id);
        if (q.normal.size() > MAX_QUEUED_PER_PLAYER) trimFar(q, world, px, pz, radiusChunks + 2);

        // Queue rings from the centre outward so the nearest chunks refresh first
        for (int r = 0; r <= radiusChunks; r++) {
            for (int cx = px - r; cx <= px + r; cx++) {
                for (int cz = pz - r; cz <= pz + r; cz++) {
                    if (Math.abs(cx - px) == r || Math.abs(cz - pz) == r) {
                        enqueue(q, id, new ChunkTask(world, cx, cz, id, r), false);
                    }
                }
            }
        }
        lastRefreshTime.put(id, now);
    }

    /**
     * Queues a refresh for specific chunk columns (keys packed as
     * {@code (cx << 32) | (cz & 0xFFFFFFFFL)}), ahead of ring refreshes.
     * Not subject to the per-player refreshChunks cooldown; callers rate-limit themselves.
     */
    public void refreshColumns(Player player, Collection<Long> columnKeys) {
        World world = player.getWorld();
        if (world == null) return;
        UUID id = player.getUniqueId();
        PlayerQueue q = queueFor(id);
        for (long key : columnKeys) {
            enqueue(q, id, new ChunkTask(world, (int) (key >> 32), (int) key, id, 0), true);
        }
    }

    public void cleanupPlayer(UUID id) {
        lastRefreshTime.remove(id);
        queues.remove(id); // its id leaves the active ring on the next drain
    }

    public void shutdown() {
        if (drainTask != null && !drainTask.isCancelled()) drainTask.cancel();
        queues.clear();
        active.clear();
        lastRefreshTime.clear();
    }

    public String stats() {
        int pending = 0;
        for (PlayerQueue q : queues.values()) pending += q.pending.size();
        return "queue:" + pending + "  players:" + active.size() + "  tracked:" + lastRefreshTime.size();
    }

    public static boolean shouldUse() {
        return !PlatformUtil.isFolia();
    }

    // ── Internal ─────────────────────────────────────────────────────────

    private PlayerQueue queueFor(UUID id) {
        return queues.computeIfAbsent(id, k -> new PlayerQueue());
    }

    private void enqueue(PlayerQueue q, UUID id, ChunkTask task, boolean priority) {
        if (!q.pending.add(task.key)) {
            if (!priority) return;
            // Already queued as a ring task: move it up front.
            if (!q.normal.removeIf(t -> t.key.equals(task.key))) return;
        }
        (priority ? q.priority : q.normal).offer(task);
        if (q.listed.compareAndSet(false, true)) active.offer(id);
    }

    /** Drops queued ring tasks in another world or farther than keep chunks; the client drops those chunks anyway. */
    private static void trimFar(PlayerQueue q, World world, int px, int pz, int keep) {
        q.normal.removeIf(t -> {
            boolean far = !world.equals(t.world())
                    || Math.abs(t.cx - px) > keep || Math.abs(t.cz - pz) > keep;
            if (far) q.pending.remove(t.key);
            return far;
        });
    }

    private void startDrainTask() {
        drainTask = Bukkit.getScheduler().runTaskTimer(plugin, this::drain, 1L, 1L);
    }

    private void drain() {
        long deadline = System.nanoTime() + DRAIN_BUDGET_NANOS;
        int processed = 0;
        int rounds = active.size(); // each listed player gets one turn per tick at most
        while (rounds-- > 0 && processed < maxPerTick && System.nanoTime() < deadline) {
            UUID id = active.poll();
            if (id == null) break;
            PlayerQueue q = queues.get(id);
            if (q == null) continue; // player left
            Player p = Bukkit.getPlayer(id);
            if (p == null || !p.isOnline()) {
                queues.remove(id, q);
                continue;
            }

            int sentForPlayer = 0;
            while (sentForPlayer < maxPerPlayerPerTick && processed < maxPerTick
                    && System.nanoTime() < deadline) {
                ChunkTask t = q.poll();
                if (t == null) break;
                q.pending.remove(t.key);
                try {
                    if (p.getWorld().equals(t.world())
                            && t.world().isChunkLoaded(t.cx, t.cz)
                            && sender.shouldSend(p, t.world(), t.cx, t.cz)) {
                        // Only to the player who needs it - World#refreshChunk
                        // would re-send it to everyone watching this chunk.
                        sender.send(p, t.world(), t.cx, t.cz);
                        sentForPlayer++;
                        processed++;
                    }
                } catch (Exception e) {
                    plugin.getLogger().warning("[FPAntiFreeCam] Chunk refresh failed ("
                            + t.cx + "," + t.cz + "): " + e.getMessage());
                }
            }

            if (q.isEmpty()) {
                q.listed.set(false);
                // Re-check: something may have been queued between the last poll and set(false).
                if (!q.isEmpty() && q.listed.compareAndSet(false, true)) active.offer(id);
            } else {
                active.offer(id); // back of the ring
            }
        }
    }

    // ── Inner record ──────────────────────────────────────────────────────

    private static class ChunkTask {
        /** Review L5: weak, so a world unloaded while refreshes are queued isn't pinned. */
        private final java.lang.ref.WeakReference<World> worldRef;
        final int   cx, cz;
        final UUID  playerId;
        /** Ring distance from player – used for priority ordering. */
        final int   ring;
        final TaskKey key;
        World world() { return worldRef.get(); }

        ChunkTask(World world, int cx, int cz, UUID playerId, int ring) {
            this.worldRef = new java.lang.ref.WeakReference<>(world); this.cx = cx; this.cz = cz;
            this.playerId = playerId; this.ring = ring;
            this.key = new TaskKey(playerId, world.getUID(), cx, cz);
        }
    }

    /**
     * PERF: the pending-set key (player, world, chunk). It was a String built
     * from all four for every queued chunk; equal exactly when that String was.
     */
    private static final class TaskKey {
        final UUID playerId, worldId;
        final int  cx, cz;
        TaskKey(UUID playerId, UUID worldId, int cx, int cz) {
            this.playerId = playerId; this.worldId = worldId; this.cx = cx; this.cz = cz;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof TaskKey)) return false;
            TaskKey k = (TaskKey) o;
            return cx == k.cx && cz == k.cz && playerId.equals(k.playerId) && worldId.equals(k.worldId);
        }

        @Override
        public int hashCode() {
            int h = playerId.hashCode();
            h = 31 * h + worldId.hashCode();
            h = 31 * h + cx;
            return 31 * h + cz;
        }
    }
}
