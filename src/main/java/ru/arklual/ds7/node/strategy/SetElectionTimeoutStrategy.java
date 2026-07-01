package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.node.RaftNode;

@Component
public class SetElectionTimeoutStrategy implements NodeStrategy {
    private final RaftNode node;

    public SetElectionTimeoutStrategy(RaftNode node) {
        this.node = node;
    }

    @Override
    public String type() {
        return MessageTypes.SET_ELECTION_TIMEOUT;
    }

    @Override
    public Message handle(Message m) {
        return node.handleSetElectionTimeout(m);
    }
}
