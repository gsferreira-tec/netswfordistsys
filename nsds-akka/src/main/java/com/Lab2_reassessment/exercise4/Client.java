package com.Lab2_reassessment.exercise4;

import akka.actor.AbstractActor;
import akka.actor.Props;
import akka.actor.ActorRef;

public class Client extends AbstractActor {
    
    private ActorRef server;

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
        .match(SleepMsg.class, this::onSleep)
        .match(WakeupMsg.class, this::onWake)
        .match(ServerMsg.class, this::onServerReply)
        .match(OtherMessage.class, this::onOther)
        .build();
    }

    public Client(ActorRef server) {
        this.server = server;
    }

    public void onSleep(SleepMsg m) {
        server.tell(m, getSelf());
    }

    public void onWake(WakeupMsg m) {
        server.tell(m, getSelf());
    }

    public void onServerReply(ServerMsg m) {
        System.out.println("[CLIENT] Server reply: " + m.getMsg());
    }

    public void onOther(OtherMessage m) {
        server.tell(m, getSelf());
    }

    static Props props(ActorRef server) {
        return Props.create(Client.class, server);
    }

}
