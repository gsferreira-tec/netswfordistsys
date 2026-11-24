package com.evaluation23_reassessment;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;

import akka.actor.AbstractActor;
import akka.actor.AbstractActorWithStash;
import akka.actor.Props;
import akka.actor.SupervisorStrategy;
import akka.actor.ActorRef;
import akka.actor.OneForOneStrategy;
import akka.japi.pf.DeciderBuilder;

public class DispatcherActor extends AbstractActorWithStash {

	private final static int NO_PROCESSORS = 2;
	private static final int ROUND_ROBIN = 0;
	private static final int LOAD_BALANCER = 1;
	private boolean logic = true; 
	private ArrayList<ActorRef> CPUs = new ArrayList<>(); 
	private final HashMap<ActorRef, ActorRef> assigned = new HashMap<>(); // sensor -> processor
	private int idx = 0;

	public DispatcherActor() {
		for(int i = 0; i < NO_PROCESSORS; i++) {
			CPUs.add(getContext().actorOf(SensorProcessorActor.props(), "cpu" + i));
		}
	}

	@Override
	public AbstractActor.Receive createReceive() {
		return receiveBuilder()
			.match(TemperatureMsg.class, this::onTemperature)
			.match(DispatchLogicMsg.class, this::onDispLogic)
			.build(); // TO CHANGE 
	}

	private static SupervisorStrategy strategy = new OneForOneStrategy(
		1,
		Duration.ofMinutes(1),
		DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.resume())
		.build()
	);

	@Override 
	public SupervisorStrategy supervisorStrategy() {
		return strategy;
	}

	private void onTemperature(TemperatureMsg m) {
		if(!logic) {
			dispatchDataRoundRobin(m);
		} else dispatchDataLoadBalancer(m);
	}
	

	private void dispatchDataLoadBalancer(TemperatureMsg msg) {
		ActorRef sensor = msg.getSender();
		ActorRef cpu = assigned.get(sensor);

		if (cpu == null) {                 // first reading from this sensor
			cpu = leastLoaded();
			assigned.put(sensor, cpu);
		}
		cpu.tell(msg, getSelf());
	}

	private ActorRef leastLoaded() {
		ActorRef best = CPUs.get(0);
		int bestCount = Integer.MAX_VALUE;
		for (ActorRef c : CPUs) {
			int n = 0;
			for (ActorRef p : assigned.values()) if (p.equals(c)) n++;
			if (n < bestCount) { bestCount = n; best = c; }
		}
		return best;
	}

	private void dispatchDataRoundRobin(TemperatureMsg msg) {	
		if(idx == (NO_PROCESSORS-1)) idx = 0;
		else idx++;
		CPUs.get(idx).tell(msg, getSelf());
	}

	private boolean onDispLogic(DispatchLogicMsg m) {
		if(m.getLogic() == ROUND_ROBIN) logic = false;
		else if(m.getLogic() == LOAD_BALANCER) logic = true;

		return logic;
	}

	static Props props() {
		return Props.create(DispatcherActor.class);
	}
}
