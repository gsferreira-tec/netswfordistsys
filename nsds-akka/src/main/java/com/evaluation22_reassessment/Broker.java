package com.evaluation22_reassessment;

import java.time.Duration;

import akka.actor.AbstractActorWithStash;
import akka.actor.ActorRef;
import akka.actor.Props;
import akka.japi.pf.DeciderBuilder;
import akka.actor.SupervisorStrategy;
import akka.actor.OneForOneStrategy;

public class Broker extends AbstractActorWithStash {

    private final ActorRef worker1 = getContext().actorOf(Worker.props(), "worker1"); 
    private final ActorRef worker2 = getContext().actorOf(Worker.props(), "worker2");
    private boolean isOn = false;

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
            .match(PublishMsg.class, this::onPublish)
            .match(SubscribeMsg.class, this::onSubscribe)
            .match(BatchMsg.class, this::onBatch)
            .build();
    }

    @Override 
    public SupervisorStrategy supervisorStrategy() {
            SupervisorStrategy strategy = new OneForOneStrategy(
            1,
            Duration.ofMinutes(1),
            DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.resume()).
            build()
        );

        return strategy;
    }

    public void onPublish(PublishMsg m) {
        if(!isOn) {
            worker1.tell(m, getSelf());
            worker2.tell(m, getSelf());
        } else stash();
    }

    public void onSubscribe(SubscribeMsg m) {
        if(!isOn) {
            if(m.getKey() % 2 == 0) {
                worker1.tell(m, getSelf());
            } else {
                worker2.tell(m, getSelf());
            } 
        } else stash();
    }

    public void onBatch(BatchMsg m) {
        this.isOn = m.isOn();
        if(!isOn) unstashAll();
    }

    static Props props() {
        return Props.create(Broker.class);
    }
}
