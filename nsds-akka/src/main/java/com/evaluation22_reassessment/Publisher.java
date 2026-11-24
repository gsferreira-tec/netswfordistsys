package com.evaluation22_reassessment;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

public class Publisher extends AbstractActor {

    private final ActorRef broker;

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
            .match(PublishMsg.class, this::onPublish)
            .build();
    }

    public Publisher(ActorRef broker) {
        this.broker = broker;
    }

    public void onPublish(PublishMsg m) {
        broker.tell(m, getSelf());
    }

    static Props props(ActorRef broker) {
        return Props.create(Publisher.class, broker);
    }
}
