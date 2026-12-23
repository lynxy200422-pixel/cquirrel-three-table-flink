package org.hkust.mycquirrel;

import java.io.Serializable;

public class Lineitem implements Serializable {

    private Integer orderKey;
    private Integer lineNumber;

    private String commitDate;
    private String receiptDate;

    public Lineitem() {
    }

    public Lineitem(
            Integer orderKey,
            Integer lineNumber,
            String commitDate,
            String receiptDate) {

        this.orderKey = orderKey;
        this.lineNumber = lineNumber;
        this.commitDate = commitDate;
        this.receiptDate = receiptDate;
    }

    public Integer getOrderKey() {
        return orderKey;
    }

    public Integer getLineNumber() {
        return lineNumber;
    }

    public String getCommitDate() {
        return commitDate;
    }

    public String getReceiptDate() {
        return receiptDate;
    }

    @Override
    public String toString() {
        return "Lineitem{"
                + "orderKey=" + orderKey
                + ", lineNumber=" + lineNumber
                + ", commitDate='" + commitDate + '\''
                + ", receiptDate='" + receiptDate + '\''
                + '}';
    }
}
