package com.Lab1_reassessment.ContactList;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

public class Client extends AbstractActor {
	
	private final ActorRef server;
	
	public Client(ActorRef server) {
		this.server = server;
	}

	@Override 
	public Receive createReceive() {
		return receiveBuilder()
		.match(GetMsg.class, this::onGet)
		.match(PutMsg.class, this::onPut)
		.match(RepMsg.class, this::onReply)
		.build();
	}
	
	public void onPut(PutMsg m) {
		server.tell(m, getSelf());
		System.out.println("[CLIENT] Sent message to server with name " + m.getName() + " and address " + m.getAddress());
	} 

	public void onGet(GetMsg m) {
		server.tell(m, getSelf());
		System.out.println("[CLIENT] Sent a message to server asking for the address for " + m.getName());
	}
	
	public void onReply(RepMsg m) {
		System.out.println("[CLIENT] Server replied that address for " + m.getName() + " is " + m.getAddress());
	}
	
	static Props props(ActorRef server) {
		return Props.create(Client.class, server);
	}
}
