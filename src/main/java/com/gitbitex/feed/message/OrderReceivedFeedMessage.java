package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

// Hệ thống đã nhận yêu cầu đặt lệnh
//Ngay sau bước validate ban đầu, trước khi lệnh vào sổ hoặc khớp
// Nguồn: Order/Matching layer.
@Getter
@Setter
public class OrderReceivedFeedMessage {
    private String type = "received";
    private String time;
    private String productId;
    private long sequence;
    private String orderId;
    private String size;
    private String price;
    private String funds;
    private String side;
    private String orderType;
}
