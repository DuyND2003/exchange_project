package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

// Lệnh đã vào sổ lệnh (còn phần chưa khớp).
// au khi lệnh không/khớp một phần và phần còn lại treo trong book
// Nguồn: Matching Engine.
@Getter
@Setter
public class OrderOpenFeedMessage {
    private String type = "open";
    private String productId;
    private long sequence;
    private String time;
    private String orderId;
    private String remainingSize;
    private String price;
    private String side;
}
