package com.evaluation23_reassessment;

import akka.actor.AbstractActor;
import akka.actor.Props;

public class SensorProcessorActor extends AbstractActor {

	private double currentAverage = 0;
	private double sum = 0;
	private double readings = 0;

	@Override
	public Receive createReceive() {
		return receiveBuilder()
			.match(TemperatureMsg.class, this::gotData)
			.build();
	}

	private void gotData(TemperatureMsg msg) throws Exception {

		System.out.println("SENSOR PROCESSOR " + self() + ": Got data from " + msg.getSender());

		if(msg.getTemperature() < 0) {
			throw new RuntimeException("["+ getSelf() + "] ");
		} else {
			readings++;
			sum += msg.getTemperature();
			currentAverage = sum / readings; 
		}
		System.out.println("SENSOR PROCESSOR " + self() + ": Current avg is " + currentAverage);
	}


	static Props props() {
		return Props.create(SensorProcessorActor.class);
	}

	public SensorProcessorActor() {
	}
}
