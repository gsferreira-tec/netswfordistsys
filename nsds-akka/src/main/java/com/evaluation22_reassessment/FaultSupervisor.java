package com.evaluation22_reassessment;

import java.time.Duration;

import akka.actor.AbstractActor;
import akka.actor.OneForOneStrategy;
import akka.actor.SupervisorStrategy;
import akka.japi.pf.DeciderBuilder;
import akka.actor.Props;

public class FaultSupervisor extends AbstractActor {


    @Override 
    public Receive createReceive() {
        return receiveBuilder()
            .match(Props.class, this::onContext)
            .build();
    }


    public static SupervisorStrategy strategy = new OneForOneStrategy(
        10,
        Duration.ofMinutes(3),
        DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.resume())
        .build()
    );

    @Override 
    public SupervisorStrategy supervisorStrategy() {
        return strategy;
    }

    public void onContext(Props props) {
        getSender().tell(getContext().actorOf(props, "worker1"), getSelf());
        getSender().tell(getContext().actorOf(props, "worker2"), getSelf());
    }

    static Props props() {
        return Props.create(FaultSupervisor.class);
    } 
}