package ru.arklual.ds7.node.strategy;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.DelayController;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;

@Component
public class SetDelayStrategy implements NodeStrategy {
    private final DelayController delay;

    public SetDelayStrategy(DelayController delay) {
        this.delay = delay;
    }

    @Override
    public String type() {
        return MessageTypes.SET_DELAY;
    }

    @Override
    public Message handle(Message m) {
        delay.set(m.delayMs == null ? 0L : m.delayMs);
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = m.requestId;
        r.status = MessageTypes.OK;
        return r;
    }
}
