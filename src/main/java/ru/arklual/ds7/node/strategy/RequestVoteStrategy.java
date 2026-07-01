package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.node.RaftNode;

@Component
public class RequestVoteStrategy implements NodeStrategy {
    private final RaftNode node;

    public RequestVoteStrategy(RaftNode node) {
        this.node = node;
    }

    @Override
    public String type() {
        return MessageTypes.REQUEST_VOTE;
    }

    @Override
    public Message handle(Message m) {
        return node.election().handleVoteRequest(m);
    }
}
