package com.Lab2_reassessment.exercise6;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

public class Client extends AbstractActor{

    private ActorRef server;

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
        .match(TextMsg.class, this::onText)
        .match(ReplyMsg.class, this::onReply)
        .build();
    }

    public Client(ActorRef server) {
        this.server = server;
    } 

    public void onText(TextMsg text) {
        server.tell(new TextMsg(text.getText()), getSelf());
    }

    public void onReply(ReplyMsg reply) {
        System.out.println("[CLIENT] Server reply: " + reply.getText());
    }

    static Props props(ActorRef server) {
        return Props.create(Client.class, server);
    }
}
