package com.Lab2_reassessment.exercise6;

import java.time.Duration;

import akka.actor.AbstractActorWithStash;
import akka.actor.ActorRef;
import akka.actor.Props;

public class Server extends AbstractActorWithStash{

    private boolean busy = false;
    private String upperCaseText = "";
    private ActorRef client; 

    @Override 
    public Receive createReceive(){
        return receiveBuilder()
        .match(TextMsg.class, this::onText)
        .match(DoneMsg.class, this::onDone)
        .build();
    }

    public void onText(TextMsg text) {
        
        
        if(busy) stash();
        else {
            client = getSender();
            
            System.out.println("[SERVER] Processing " + text.getText());
            
            busy = true;
            upperCaseText = text.getText().toUpperCase();
            
            getContext().getSystem().scheduler().scheduleOnce(
                Duration.ofSeconds(5), 
                getSelf(), 
                new DoneMsg(),
                getContext().getDispatcher(),
                ActorRef.noSender()
            ); // notify myself that the processing is done
        }
    }
    
    public void onDone(DoneMsg m) {
        busy = false;
        unstashAll();
        client.tell(new ReplyMsg(upperCaseText), getSelf());
    }

    static Props props() {
        return Props.create(Server.class);
    }
}
