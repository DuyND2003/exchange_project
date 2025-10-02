package com.gitbitex.feed.message;

import lombok.Getter;
import lombok.Setter;

//Ý nghĩa: Bản ghi nến (OHLCV) cho granularity (60s/300s/1h…).
// Khi phát: Khi nến đóng (hoặc cập nhật tiến trình nếu bạn thiết kế vậy).
// Nguồn: CandleMakerThread (gom trades theo khung thời gian).
@Getter
@Setter
public class CandleFeedMessage {
    private String type = "candle";
    private String productId;
    private long sequence;
    private int granularity;
    private long time;
    private String open;
    private String close;
    private String high;
    private String low;
    private String volume;
}
