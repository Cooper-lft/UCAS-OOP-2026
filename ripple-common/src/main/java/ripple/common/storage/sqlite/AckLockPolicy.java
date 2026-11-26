package ripple.common.storage.sqlite;

import java.util.UUID;

interface AckLockPolicy {
    LockHandle acquire(UUID uuid) throws InterruptedException;

    int entryCount();
}
