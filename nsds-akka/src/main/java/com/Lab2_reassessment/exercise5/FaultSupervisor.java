package com.Lab2_reassessment.exercise5;

import java.time.Duration;

import akka.actor.AbstractActor;
import akka.actor.OneForOneStrategy;
import akka.actor.Props;
import akka.japi.pf.DeciderBuilder;
import akka.actor.SupervisorStrategy;

public class FaultSupervisor extends AbstractActor {

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
            .match(Props.class, this::onContext)
            .build();
    }

    private static SupervisorStrategy strategy = new OneForOneStrategy(
        10,
        Duration.ofMinutes(1),
        DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.resume())
        // DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.restart())
        .build()
    );

    @Override 
    public SupervisorStrategy supervisorStrategy() {
        return strategy;
    }

    public void onContext(Props props) {
        getSender().tell(getContext().actorOf(props, "server"), getSelf());
    }

    static Props props() {
        return Props.create(FaultSupervisor.class);
    }
}
