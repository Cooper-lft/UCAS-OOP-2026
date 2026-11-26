package ripple.common.storage.sqlite;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

final class AckLockManager implements AckLockPolicy {
    private final ConcurrentHashMap<UUID, LockEntry> entries = new ConcurrentHashMap<>();

    private static final class LockEntry {
        final ReentrantLock lock = new ReentrantLock();
        // Accessed only in compute callbacks for this UUID. Includes waiters.
        int users;
    }

    @Override
    public LockHandle acquire(UUID uuid) throws InterruptedException {
        LockEntry entry = entries.compute(uuid, (key, current) -> {
            LockEntry registered = current == null ? new LockEntry() : current;
            registered.users++;
            return registered;
        });

        boolean acquired = false;
        try {
            LockHandle handle = LockHandle.acquire(entry.lock, () -> unregister(uuid, entry));
            acquired = true;
            return handle;
        } finally {
            if (!acquired) unregister(uuid, entry);
        }
    }

    private void unregister(UUID uuid, LockEntry entry) {
        entries.compute(uuid, (key, current) -> {
            if (current != entry || entry.users <= 0) {
                throw new IllegalStateException("ACK lock registration does not match the current entry");
            }
            return --entry.users == 0 ? null : entry;
        });
    }

    @Override
    public int entryCount() {
        return entries.size();
    }
}
