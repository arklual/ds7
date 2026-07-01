package ru.arklual.ds7.network;

public final class DelayController {
    private volatile long delayMs = 0L;

    public void set(long ms) {
        this.delayMs = Math.max(0L, ms);
    }

    public long get() {
        return delayMs;
    }

    public void apply() {
        long ms = delayMs;
        if (ms > 0) {
            try {
                Thread.sleep(ms);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
