package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.node.RaftNode;

@Component
public class ClientPutStrategy implements NodeStrategy {
    private final RaftNode node;

    public ClientPutStrategy(RaftNode node) {
        this.node = node;
    }

    @Override
    public String type() {
        return MessageTypes.CLIENT_PUT;
    }

    @Override
    public Message handle(Message m) {
        return node.handleClientPut(m);
    }
}
