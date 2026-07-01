package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.PartitionController;

@Component
public class HealStrategy implements NodeStrategy {
    private final PartitionController partition;

    public HealStrategy(PartitionController partition) {
        this.partition = partition;
    }

    @Override
    public String type() {
        return MessageTypes.HEAL;
    }

    @Override
    public Message handle(Message m) {
        partition.heal();
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = m.requestId;
        r.status = MessageTypes.OK;
        return r;
    }
}
