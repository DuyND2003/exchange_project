package com.gitbitex.marketdata.manager;

import com.gitbitex.marketdata.entity.TradeEntity;
import com.gitbitex.marketdata.repository.TradeRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Collection;

/**
 * TradeManager
 *
 * Layer: Domain Service / Trade Data Manager
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu giao dịch (TradeEntity).
 * - Chịu trách nhiệm lưu các bản ghi trade từ Matching Engine xuống database qua TradeRepository.
 *
 * Hành vi:
 * - saveAll(trades):
 *      + Nếu danh sách trống thì thoát ngay (tránh hit DB không cần thiết).
 *      + Ghi nhận thời điểm bắt đầu (t1) để đo thời gian thao tác DB.
 *      + Gọi tradeRepository.saveAll(trades) để insert/update dữ liệu.
 *      + Log lại số bản ghi đã lưu và thời gian xử lý (ms) để theo dõi hiệu năng.
 *
 * Ý nghĩa:
 * - Đảm bảo tất cả các trade khớp lệnh được persist an toàn vào DB để phục vụ báo cáo, hiển thị lịch sử giao dịch,
 *   và tính toán thống kê (volume, giá trung bình, …).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TradeManager {
    private final TradeRepository tradeRepository;

    public void saveAll(Collection<TradeEntity> trades) {
        if (trades.isEmpty()) {
            return;
        }

        long t1 = System.currentTimeMillis();
        tradeRepository.saveAll(trades);
        logger.info("saved {} trade(s) ({}ms)", trades.size(), System.currentTimeMillis() - t1);
    }
}

