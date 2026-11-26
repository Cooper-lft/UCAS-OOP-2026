package ripple.common.storage.sqlite;

import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

final class StripedAckLockPolicy implements AckLockPolicy {
    private final ReentrantLock[] stripes;

    StripedAckLockPolicy(int stripeCount) {
        if (stripeCount < 1) throw new IllegalArgumentException("ACK lock stripe count must be positive");
        stripes = new ReentrantLock[stripeCount];
        for (int i = 0; i < stripes.length; i++) stripes[i] = new ReentrantLock();
    }

    @Override
    public LockHandle acquire(UUID uuid) throws InterruptedException {
        int index = Math.floorMod(uuid.hashCode(), stripes.length);
        return LockHandle.acquire(stripes[index], null);
    }

    @Override
    public int entryCount() {
        return stripes.length;
    }
}
