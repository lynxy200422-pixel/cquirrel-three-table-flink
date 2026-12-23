package org.hkust.mycquirrel;

import java.io.Serializable;

public class Update<T> implements Serializable {

    public enum Operation {
        INSERT,
        DELETE
    }

    private Operation operation;
    private T data;

    public Update() {
    }

    public Update(Operation operation, T data) {
        this.operation = operation;
        this.data = data;
    }

    public Operation getOperation() {
        return operation;
    }

    public T getData() {
        return data;
    }

    @Override
    public String toString() {
        return operation + ": " + data;
    }
}
