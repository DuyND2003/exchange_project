package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

// Lệnh kết thúc vòng đời: hoặc FILLED (khớp hết) hoặc CANCELLED
//Khi remainingSize về 0 (filled) hoặc khi lệnh bị hủy/expire.
// Nguồn: Matching Engine.
@Getter
@Setter
public class OrderDoneFeedMessage {
    private String type = "done";
    private String productId;
    private long sequence;
    private String orderId;
    private String remainingSize;
    private String price;
    private String side;
    private String reason;
    private String time;
}


