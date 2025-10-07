package com.gitbitex.feed.message;

import com.gitbitex.marketdata.orderbook.L2OrderBookChange;
import lombok.Getter;
import lombok.Setter;

import java.util.Date;
import java.util.List;

/**
 * {
 * "type": "l2update",
 * "product_id": "BTC-USD",
 * "time": "2019-08-14T20:42:27.265Z",
 * "changes": [
 * [
 * "buy",
 * "10101.80000000",
 * "0.162567"
 * ]
 * ]
 * }
 */
@Getter
@Setter
/**
 * truyền cập nhật thay đổi (incremental updates) trong sổ lệnh cấp độ 2 (Level 2 Order Book) của sàn giao dịch.
 * Ban đầu frontend nhận L2SnapshotFeedMessage → ảnh chụp toàn bộ sổ lệnh.
 * Sau đó, hệ thống chỉ gửi L2UpdateFeedMessage để thông báo những thay đổi nhỏ như lệnh mới, lệnh bị hủy, hoặc khối lượng cập nhật.
  */

public class L2UpdateFeedMessage {
    private String type = "l2update";
    private String productId;
    private String time;    // Xác định thời điểm update được tạo — giúp frontend hoặc hệ thống sắp xếp thứ tự chính xác.
    private List<L2OrderBookChange> changes; // Danh sách các thay đổi cụ thể trong sổ lệnh.

    public L2UpdateFeedMessage() {
    }

    public L2UpdateFeedMessage(String productId, List<L2OrderBookChange> l2OrderBookChanges) {
        this.productId = productId;
        this.time = new Date().toInstant().toString();
        this.changes = l2OrderBookChanges;
    }
}
