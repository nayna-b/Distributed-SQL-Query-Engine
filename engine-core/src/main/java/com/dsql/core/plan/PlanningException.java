package com.dsql.core.plan;

/** A query the engine refuses, with a message meant for the user. */
public class PlanningException extends RuntimeException {
    public PlanningException(String message) { super(message); }
    public PlanningException(String message, Throwable cause) { super(message, cause); }
}
