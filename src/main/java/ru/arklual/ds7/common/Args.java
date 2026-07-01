package ru.arklual.ds7.common;

import java.util.LinkedHashMap;
import java.util.Map;

public final class Args {
    private final Map<String, String> map = new LinkedHashMap<>();

    public Args(String[] argv) {
        for (int i = 0; i < argv.length; i++) {
            String a = argv[i];
            if (a.startsWith("--") && a.contains("=")) {
                int eq = a.indexOf('=');
                map.put(a.substring(2, eq), a.substring(eq + 1));
            } else if (a.startsWith("--")) {
                String key = a.substring(2);
                if (i + 1 < argv.length && !argv[i + 1].startsWith("--")) {
                    map.put(key, argv[++i]);
                } else {
                    map.put(key, "true");
                }
            }
        }
    }

    public String require(String key) {
        String v = map.get(key);
        if (v == null) {
            throw new IllegalArgumentException("Missing required arg: --" + key);
        }
        return v;
    }

    public String getOrDefault(String key, String fallback) {
        return map.getOrDefault(key, fallback);
    }

    public int getInt(String key, int fallback) {
        String v = map.get(key);
        return v == null ? fallback : Integer.parseInt(v);
    }
}
