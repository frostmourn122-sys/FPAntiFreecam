package me.fleoxxzy.FPAntiFreeCam;

import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.world.ChunkUnloadEvent;
import org.bukkit.event.world.WorldLoadEvent;
import org.bukkit.event.world.WorldUnloadEvent;

/**
 * Keeps the Smart Fill palette cache bounded (review C3).
 *
 * The cache used to grow with every chunk column ever sent and was only
 * cleared on disable. Now:
 * - a column is dropped when the server unloads its chunk: no client can
 *   still hold it, the server sends no more block changes for it, and the
 *   next CHUNK_DATA rebuilds the palette;
 * - a whole world is dropped when it unloads or (re)loads, so a deleted and
 *   recreated world with the same name never reuses old palettes.
 *
 * On Folia ChunkUnloadEvent fires on the owning region thread; the cache is
 * a ConcurrentHashMap, so this is safe from any thread.
 */
final class SmartFillCacheListener implements Listener {

    private final ChunkListener chunkListener;

    SmartFillCacheListener(ChunkListener chunkListener) {
        this.chunkListener = chunkListener;
    }

    private SmartFillEngine engine() {
        return chunkListener != null ? chunkListener.getSmartFill() : null;
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onChunkUnload(ChunkUnloadEvent event) {
        SmartFillEngine e = engine();
        if (e == null) return;
        e.evictColumn(event.getWorld().getName(), event.getChunk().getX(), event.getChunk().getZ());
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onWorldUnload(WorldUnloadEvent event) {
        if (event.isCancelled()) return;
        SmartFillEngine e = engine();
        if (e != null) e.clearWorld(event.getWorld().getName());
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onWorldLoad(WorldLoadEvent event) {
        SmartFillEngine e = engine();
        if (e != null) e.clearWorld(event.getWorld().getName());
    }
}
