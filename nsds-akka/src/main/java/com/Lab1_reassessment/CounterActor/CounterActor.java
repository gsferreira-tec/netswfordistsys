package com.Lab1_reassessment.CounterActor;

import akka.actor.AbstractActorWithStash;
import akka.actor.Props;

public class CounterActor extends AbstractActorWithStash {

	private int counter = 0;

	public CounterActor() {
		this.counter = 0;
	}

	@Override 
	public Receive createReceive() {
		return receiveBuilder()
			//.match(SimpleMessage.class, this::onSimpleMessage)
			//.match(NewMessage.class, this::onNewMessage)
			.match(NewMessage.class, this::onNewMessage)
			.match(SimpleMessage.class, this::onMessage)
			.build();
	}

	
	private void onMessage(SimpleMessage m) {
		if(m.getMsg() == "Increment the counter") {
			counter++;
			unstashAll();
			System.out.println("Some messages were unstashed since the counter is no longer 0");
		} else if(m.getMsg() == "Decrement the counter" && counter != 0) {
			counter--;
		} else {
			stash();
			System.out.println("Message was stashed because the counter cannot go below " + counter);
		}
		displayCounter(counter);
	}
	
	private void onSimpleMessage(SimpleMessage m) {
		counter++;
		displayCounter(counter);
	}

	private void onNewMessage(NewMessage m) {
		if(counter != 0) {
			counter--;
		} else stash();
		displayCounter(counter);
	}
	
	void displayCounter(int cntr) {
		System.out.println("Counter: " + cntr);
	}

	public static Props props() {
		return Props.create(CounterActor.class);
	}

}
