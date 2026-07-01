package ru.arklual.ds7.node.strategy;

import ru.arklual.ds7.network.Message;

public interface NodeStrategy {
    String type();

    Message handle(Message m);
}
