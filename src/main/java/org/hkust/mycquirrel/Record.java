package org.hkust.mycquirrel;

import java.io.Serializable;

public class Record implements Serializable {

    private String key;
    private Integer value;

    public Record() {
    }

    public Record(String key, Integer value) {
        this.key = key;
        this.value = value;
    }

    public String getKey() {
        return key;
    }

    public Integer getValue() {
        return value;
    }

    @Override
    public String toString() {
        return key + ", " + value;
    }
}
