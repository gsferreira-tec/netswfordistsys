package com.evaluation22_reassessment;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

public class Subscriber extends AbstractActor{

    private final ActorRef broker;

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
            .match(SubscribeMsg.class, this::onSubscribe)
            .match(NotifyMsg.class, this::onReply)
            .build();
    }

    public Subscriber(ActorRef broker) {
        this.broker = broker;
    }

    public void onSubscribe(SubscribeMsg m) {
        broker.tell(m, getSelf());
    }

    public void onReply(NotifyMsg m) {
        System.out.println("[SUB] Notification: " + m.getValue());
    }

    static Props props(ActorRef broker) {
        return Props.create(Subscriber.class, broker);
    }
}
