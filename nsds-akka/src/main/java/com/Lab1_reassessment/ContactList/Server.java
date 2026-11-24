package com.Lab1_reassessment.ContactList;

import java.util.HashMap;
import akka.actor.AbstractActor;
import akka.actor.Props;

public class Server extends AbstractActor {

    private HashMap<String, String> ContactList = new HashMap<>();

    @Override 
    public Receive createReceive() {
        return receiveBuilder()
        .match(PutMsg.class, this::onPut)
        .match(GetMsg.class, this::onGet)
        .build();
    }

    public void onPut(PutMsg m) {
        ContactList.put(m.getName(), m.getAddress());
    }

    public String onGet(GetMsg m) {
        String addr = ContactList.get(m.getName());
        getSender().tell(new RepMsg(m.getName(), addr), getSelf());
        return addr;
    }


    static Props props() {
        return Props.create(Server.class);
    }
}
