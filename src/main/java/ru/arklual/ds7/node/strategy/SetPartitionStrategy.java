package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.PartitionController;

import java.util.List;

@Component
public class SetPartitionStrategy implements NodeStrategy {
    private final PartitionController partition;

    public SetPartitionStrategy(PartitionController partition) {
        this.partition = partition;
    }

    @Override
    public String type() {
        return MessageTypes.SET_PARTITION;
    }

    @Override
    public Message handle(Message m) {
        partition.setBlocked(m.blockedPeers == null ? List.of() : m.blockedPeers);
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = m.requestId;
        r.status = MessageTypes.OK;
        return r;
    }
}
