package com.Lab2_reassessment.exercise6;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Main {

    private static final int numMessages = 10;

    public static void main(String[] args) {

        ActorSystem sys = ActorSystem.create("UpperCaser");
        ActorRef server = sys.actorOf(Server.props(), "server");
        ActorRef client = sys.actorOf(Client.props(server), "client");

        sys.scheduler().scheduleOnce(
            Duration.ofSeconds(5), 
            server,
            new TextMsg("Draft"),
            sys.dispatcher(),
            ActorRef.noSender() 
        );

        final ExecutorService exec =  Executors.newFixedThreadPool(numMessages);
        for(int i = 0; i < numMessages; i++) {
            exec.submit(() -> client.tell(new TextMsg("rewrite this message in uppercase, please"), ActorRef.noSender()));
        }

    }
}
