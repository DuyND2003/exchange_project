package com.gitbitex.marketdata.entity;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;
/*
Đại diện cho 1 cây nến OHLCV trong chart
Dùng để hiển thị biểu đồ giá (trading chart).
Từ dữ liệu trade → hệ thống build thành Candle (OHLCV).
Giúp trader phân tích kỹ thuật
 */
@Getter
@Setter
public class Candle {
    private String id;
    private Date createdAt;
    private Date updatedAt;
    private String productId;
    private int granularity;  // Độ phân giải (60=1m, 300=5m, 3600=1h...)
    private long time; // Epoch đại diện cho đầu nến
    private BigDecimal open;
    private BigDecimal close;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal volume;
    private long tradeId; // Liên kết trade cuối cùng trong nến
}
