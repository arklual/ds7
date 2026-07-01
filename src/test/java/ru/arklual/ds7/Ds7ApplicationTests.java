package ru.arklual.ds7;

import org.junit.jupiter.api.Test;
import ru.arklual.ds7.network.Peer;
import ru.arklual.ds7.network.PeerTable;
import ru.arklual.ds7.node.RaftConfig;
import ru.arklual.ds7.storage.LogEntry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Ds7ApplicationTests {
    @Test
    void peerTableParsesAndRoundtrips() {
        PeerTable t = PeerTable.parse("n1=localhost:19001,n2=h2:19002,n3=h3:19003");
        assertEquals(3, t.size());
        Peer n2 = t.get("n2");
        assertEquals("h2", n2.host());
        assertEquals(19002, n2.port());
        assertEquals(2, t.others("n1").size());
        assertTrue(t.spec().contains("n2=h2:19002"));
    }

    @Test
    void peerTableRejectsGarbage() {
        assertThrows(IllegalArgumentException.class, () -> PeerTable.parse(""));
        assertThrows(IllegalArgumentException.class, () -> PeerTable.parse("n1localhost"));
    }

    @Test
    void majorityOfFiveIsThree() {
        PeerTable t = PeerTable.parse("n1=h:1,n2=h:2,n3=h:3,n4=h:4,n5=h:5");
        RaftConfig c = new RaftConfig("n1", t, 150, 300, 50, 3000, 500);
        assertEquals(3, c.majority());
    }

    @Test
    void logEntryEquality() {
        assertEquals(new LogEntry(2, "put x 1"), new LogEntry(2, "put x 1"));
        assertEquals(new LogEntry(2, "put x 1").hashCode(), new LogEntry(2, "put x 1").hashCode());
    }
}
