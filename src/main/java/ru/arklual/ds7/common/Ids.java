package ru.arklual.ds7.common;

import java.util.concurrent.atomic.AtomicLong;

public final class Ids {
    private static final AtomicLong SEQ = new AtomicLong();

    private Ids() { }

    public static String next(String prefix) {
        return prefix + "-" + Long.toHexString(System.nanoTime()) + "-" + SEQ.incrementAndGet();
    }
}
