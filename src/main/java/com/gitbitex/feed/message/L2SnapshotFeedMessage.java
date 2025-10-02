package com.gitbitex.feed.message;

import com.gitbitex.marketdata.orderbook.L2OrderBook;
import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.BeanUtils;

// Ảnh chụp đầy đủ L2 (bids/asks và khối lượng theo mức giá) tại một thời điểm.
// Khi phát: Lúc subscribe lần đầu (và có thể định kỳ); client dùng làm điểm chuẩn trước khi áp các l2update.
// Nguồn: OrderBookSnapshotThread.
@Getter
@Setter
public class L2SnapshotFeedMessage extends L2OrderBook {
    private String type = "snapshot";

    public L2SnapshotFeedMessage(L2OrderBook snapshot) {
        BeanUtils.copyProperties(snapshot, this);
    }
}
