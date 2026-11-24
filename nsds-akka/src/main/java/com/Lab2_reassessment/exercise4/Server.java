package com.Lab2_reassessment.exercise4;

import akka.actor.AbstractActorWithStash;
import akka.actor.Props;

public class Server extends AbstractActorWithStash {

    private boolean sleeping = false;

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
        .match(SleepMsg.class, this::onSleep)
        .match(WakeupMsg.class, this::onWake)
        .match(OtherMessage.class, this::onOther)
        .build();
    }

    public void onSleep(SleepMsg m) {
        System.out.println("[SERVER] Going to sleep - stashing messages in RAM!");
        sleeping = true;
    }

    public void onWake(WakeupMsg m) {
        // System.out.println("[SERVER] Client told me to wakeup - unstashing previously stashed messages.");
        sleeping = false;
        unstashAll();
        getSender().tell(new ServerMsg(m.getMsg()), getSelf());
    }

    public void onOther(OtherMessage m) {
        if(sleeping==false) 
            getSender().tell(new ServerMsg(m.getMsg()), getSelf());
        else stash();
    }

    static Props props() {
        return Props.create(Server.class);
    }
}
