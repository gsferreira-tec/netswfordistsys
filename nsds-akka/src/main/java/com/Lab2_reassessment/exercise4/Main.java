package com.Lab2_reassessment.exercise4;

import akka.actor.ActorSystem;
import akka.actor.ActorRef;

public class Main {

    public static void main(String[] args) throws Exception {

        ActorSystem sys = ActorSystem.create("System");
        ActorRef server = sys.actorOf(Server.props(), "server");
        ActorRef client = sys.actorOf(Client.props(server), "client");

        // testing stash/unstash
        client.tell(new WakeupMsg(), ActorRef.noSender());
        client.tell(new WakeupMsg(), ActorRef.noSender());
        client.tell(new WakeupMsg(), ActorRef.noSender());
        client.tell(new SleepMsg(), ActorRef.noSender());
        client.tell(new OtherMessage(), ActorRef.noSender());
        client.tell(new OtherMessage(), ActorRef.noSender());
        client.tell(new OtherMessage(), ActorRef.noSender());
        client.tell(new OtherMessage(), ActorRef.noSender());
        client.tell(new WakeupMsg(), ActorRef.noSender());
        
        sys.terminate();
    }
}
