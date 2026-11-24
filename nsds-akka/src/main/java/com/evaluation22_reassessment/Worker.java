package com.evaluation22_reassessment;

import akka.actor.AbstractActor;
import akka.actor.Props;
import akka.actor.ActorRef;

import java.util.HashMap;

public class Worker extends AbstractActor {

    private HashMap<String, ActorRef> subscriptions = new HashMap<>();

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
            .match(PublishMsg.class, this::onPublish)
            .match(SubscribeMsg.class, this::onSubscribe)
            .build();
    }


    public void onPublish(PublishMsg m) {
        if(subscriptions.containsKey(m.getTopic())) {
            subscriptions.get(m.getTopic()).tell(new NotifyMsg(m.getValue()), getSelf());
        } else {
            throw new RuntimeException("[ERROR] Failed - the topic used by Publisher does not exist!");
        }
    }

    public void onSubscribe(SubscribeMsg m) {
        subscriptions.put(m.getTopic(), m.getSender());
    }

    static Props props() {
        return Props.create(Worker.class);
    }
}
