package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

// Một giao dịch (khớp) vừa xảy ra giữa taker ↔ maker
//Mỗi lần engine khớp được một phần khối lượng (có thể nhiều match cho một order).
// Nguồn: Matching Engine / Trade persistence thread.
@Getter
@Setter
public class OrderMatchFeedMessage {
    private String type = "match";
    private String productId;
    private long tradeId;
    private long sequence;
    private String takerOrderId;
    private String makerOrderId;
    private String time;
    private String size;
    private String price;
    private String side;
}
