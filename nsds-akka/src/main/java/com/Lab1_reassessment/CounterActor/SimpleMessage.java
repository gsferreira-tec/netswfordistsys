package com.Lab1_reassessment.CounterActor;

public class SimpleMessage {
	private String msgIncrement = "Increment the counter";
    private String msgDecrement = "Decrement the counter";

    private int rand = (int) (Math.random() * 100);

    public String getMsg() {

        //System.out.println("Random value generated was: " + rand);

        if(rand % 2 == 0) return msgIncrement;
        else return msgDecrement; 
    }
}
