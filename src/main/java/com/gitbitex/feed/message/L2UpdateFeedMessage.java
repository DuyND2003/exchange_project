package com.gitbitex.feed.message;

import com.gitbitex.marketdata.orderbook.L2OrderBookChange;
import lombok.Getter;
import lombok.Setter;

import java.util.Date;
import java.util.List;

// Ý nghĩa: Gia số cập nhật L2 (thêm/sửa/xóa một mức giá).
// Khi phát: Mỗi khi có thay đổi sổ lệnh do đặt/hủy/khớp.
// Nguồn: Matching Engine → FeedMessageListener.
@Getter
@Setter
public class L2UpdateFeedMessage {
    private String type = "l2update";
    private String productId;
    private String time;
    private List<L2OrderBookChange> changes;

    public L2UpdateFeedMessage() {
    }

    public L2UpdateFeedMessage(String productId, List<L2OrderBookChange> l2OrderBookChanges) {
        this.productId = productId;
        this.time = new Date().toInstant().toString();
        this.changes = l2OrderBookChanges;
    }
}
