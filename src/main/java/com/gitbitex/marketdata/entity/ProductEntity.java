package com.gitbitex.marketdata.entity;

import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.util.Date;

/*
ProductEntity định nghĩa cặp giao dịch (market), ví dụ: BTC/USDT, ETH/VND.
Quy định min/max, độ chính xác, bước nhảy giá, phí maker/taker.
Là nền tảng để engine kiểm tra hợp lệ khi đặt lệnh.
 */
@Getter
@Setter
public class ProductEntity {
    private String id;
    private Date createdAt;
    private Date updatedAt;
    private String baseCurrency;  // Tiền cơ sở (BTC)
    private String quoteCurrency;  // Tiền định giá (USDT)
    private BigDecimal baseMinSize;
    private BigDecimal baseMaxSize;
    private BigDecimal quoteMinSize;
    private BigDecimal quoteMaxSize;
    private int baseScale; // Số chữ số thập phân cho base
    private int quoteScale;
    private float quoteIncrement;
    private float takerFeeRate;   // Phí cho taker (%)
    private float makerFeeRate;
    private int displayOrder; // Thứ tự hiển thị trên UI
}
