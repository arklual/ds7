package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.node.RaftNode;

@Component
public class LeaderQueryStrategy implements NodeStrategy {
    private final RaftNode node;

    public LeaderQueryStrategy(RaftNode node) {
        this.node = node;
    }

    @Override
    public String type() {
        return MessageTypes.LEADER_QUERY;
    }

    @Override
    public Message handle(Message m) {
        return node.handleLeaderQuery(m);
    }
}
