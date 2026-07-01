package ru.arklual.ds7.node;

import org.springframework.stereotype.Component;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.PartitionController;
import ru.arklual.ds7.node.strategy.NodeStrategy;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class NodeHandler {
    private final Map<String, NodeStrategy> byType;
    private final PartitionController partition;

    public NodeHandler(List<NodeStrategy> strategies, PartitionController partition) {
        this.byType = strategies.stream()
                .collect(Collectors.toMap(NodeStrategy::type, Function.identity()));
        this.partition = partition;
    }

    public Message handle(Message m) {
        if (isConsensus(m.type) && partition.isBlocked(m.sender())) {
            return null;
        }
        NodeStrategy s = byType.get(m.type);
        if (s == null) {
            Message err = Message.of(MessageTypes.RESPONSE);
            err.status = MessageTypes.ERROR;
            err.error = MessageTypes.ERR_BAD_REQUEST;
            err.value = "Unknown type: " + m.type;
            err.requestId = m.requestId;
            return err;
        }
        return s.handle(m);
    }

    private static boolean isConsensus(String type) {
        return MessageTypes.REQUEST_VOTE.equals(type)
                || MessageTypes.REQUEST_VOTE_RESP.equals(type)
                || MessageTypes.APPEND_ENTRIES.equals(type)
                || MessageTypes.APPEND_ENTRIES_RESP.equals(type);
    }
}
