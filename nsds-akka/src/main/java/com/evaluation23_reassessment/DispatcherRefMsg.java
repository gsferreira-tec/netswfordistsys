package com.evaluation23_reassessment;

import akka.actor.ActorRef;

public class DispatcherRefMsg {
    private final ActorRef dispatcher;

    public DispatcherRefMsg(ActorRef dispatcher) {
        this.dispatcher = dispatcher;
    }

    public ActorRef getRef() {
        return dispatcher;
    }
}
