package com.Lab2_reassessment.exercise5;

import akka.actor.ActorSystem;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import akka.actor.ActorRef;
import akka.pattern.Patterns;

import java.time.Duration;

public class Main {

	private static final int numThreads = 7;

	public static void main(String[] args) throws Exception {
		ActorSystem sys = ActorSystem.create("Contacts");
		ActorRef faultSupervisor = sys.actorOf(FaultSupervisor.props(), "supervisor");
		ActorRef server = (ActorRef) Patterns.ask(faultSupervisor, Server.props(), Duration.ofMinutes(5)).toCompletableFuture().get();
		// ActorRef server = sys.actorOf(Server.props(), "server");
		ActorRef client = sys.actorOf(Client.props(server), "client");
		

		final ExecutorService exec = Executors.newFixedThreadPool(numThreads);

		for(int i = 0; i < numThreads; i++) {
			if(i==0) exec.submit(() -> client.tell(new PutMsg("Fernando", "fernando.oliveira@polimi.it"), ActorRef.noSender()));
			if(i==1) exec.submit(() -> client.tell(new PutMsg("Fabrizio", "fabrizio.lavezzi@polimi.it"), ActorRef.noSender()));
			if(i==2) exec.submit(() -> client.tell(new PutMsg("Juan", "juan.riveras@polimi.it"), ActorRef.noSender()));
			if(i==3) exec.submit(() -> client.tell(new PutMsg("Fail!", null), ActorRef.noSender())); 
			if(i==4) exec.submit(() -> client.tell(new GetMsg("Fernando"), ActorRef.noSender()));
			if(i==5) exec.submit(() -> client.tell(new GetMsg("Fabrizio"), ActorRef.noSender()));
			if(i==6) {
				exec.submit(() -> client.tell(new GetMsg("Juan"), ActorRef.noSender()));
				break;
			}	
		}
		
		System.in.read();
		sys.terminate();
	}
}
