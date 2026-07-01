package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.node.RaftNode;

@Component
public class StatusQueryStrategy implements NodeStrategy {
    private final RaftNode node;

    public StatusQueryStrategy(RaftNode node) {
        this.node = node;
    }

    @Override
    public String type() {
        return MessageTypes.STATUS_QUERY;
    }

    @Override
    public Message handle(Message m) {
        return node.handleStatusQuery(m);
    }
}
