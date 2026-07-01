package ru.arklual.ds7;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.arklual.ds7.storage.FileDurableState;
import ru.arklual.ds7.storage.LogEntry;
import ru.arklual.ds7.storage.PersistentState;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class StorageTest {
    @Test
    void metaAndLogSurviveReopen(@TempDir Path dir) {
        FileDurableState a = new FileDurableState(dir, true);
        a.saveMeta(3, "n4");
        a.appendLog(new LogEntry(1, "put x 1"));
        a.appendLog(new LogEntry(3, "put y 2"));

        FileDurableState b = new FileDurableState(dir, true);
        PersistentState s = b.readAll();
        assertEquals(3, s.currentTerm());
        assertEquals("n4", s.votedFor());
        assertEquals(2, s.log().size());
        assertEquals(new LogEntry(1, "put x 1"), s.log().get(0));
        assertEquals(new LogEntry(3, "put y 2"), s.log().get(1));
    }

    @Test
    void metaOverwriteKeepsLatest(@TempDir Path dir) {
        FileDurableState a = new FileDurableState(dir, false);
        a.saveMeta(1, "n1");
        a.saveMeta(2, null);
        PersistentState s = new FileDurableState(dir, false).readAll();
        assertEquals(2, s.currentTerm());
        assertNull(s.votedFor());
    }

    @Test
    void truncateDropsTail(@TempDir Path dir) {
        FileDurableState a = new FileDurableState(dir, true);
        a.appendLog(new LogEntry(1, "put a 1"));
        a.appendLog(new LogEntry(1, "put b 2"));
        a.appendLog(new LogEntry(2, "put c 3"));
        a.truncateLog(1);
        a.appendLog(new LogEntry(2, "put d 4"));

        PersistentState s = new FileDurableState(dir, true).readAll();
        assertEquals(2, s.log().size());
        assertEquals(new LogEntry(1, "put a 1"), s.log().get(0));
        assertEquals(new LogEntry(2, "put d 4"), s.log().get(1));
    }
}
