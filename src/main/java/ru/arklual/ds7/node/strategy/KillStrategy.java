package ru.arklual.ds7.node.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;

@Component
public class KillStrategy implements NodeStrategy {
    private static final Logger log = LoggerFactory.getLogger(KillStrategy.class);

    @Override
    public String type() {
        return MessageTypes.KILL;
    }

    @Override
    public Message handle(Message m) {
        log.warn("KILL received — exiting after reply (persistent state kept on disk)");
        Thread t = new Thread(() -> {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.exit(0);
        }, "ds7-kill");
        t.setDaemon(false);
        t.start();
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = m.requestId;
        r.status = MessageTypes.OK;
        r.value = "killing";
        return r;
    }
}
