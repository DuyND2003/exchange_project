package com.gitbitex.matchingengine;

import com.gitbitex.matchingengine.snapshot.EngineSnapshotManager;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import javax.annotation.Nullable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * MatchingEngineLoader
 *
 * Trách nhiệm:
 * - Định kỳ (mỗi phút) tạo mới một MatchingEngine từ snapshot mới nhất trong DB.
 * - Lưu MatchingEngine này vào biến preperedMatchingEngine để có thể dùng khi cần (ví dụ: switch sang engine mới).
 *
 * Thành phần:
 * - engineSnapshotManager: lấy snapshot state từ MongoDB.
 * - messageSender: để MatchingEngine mới có thể phát message.
 * - preperedMatchingEngine: instance MatchingEngine đã khởi tạo sẵn (volatile để thread-safe).
 *
 * Cơ chế:
 * - startRefreshPreparingMatchingEnginePeriodically():
 *   + Dùng ScheduledThreadPool chạy mỗi 1 phút.
 *   + Tạo MatchingEngine mới từ snapshot.
 *   + Nếu lỗi → log error, không crash toàn bộ tiến trình.
 *
 * => Đây là "background loader" giúp luôn có sẵn một MatchingEngine được phục hồi từ snapshot,
 *    để hệ thống có thể khởi động nhanh hoặc failover khi cần.
 */

@Slf4j
@Component
public class MatchingEngineLoader {
    private final EngineSnapshotManager engineSnapshotManager;
    private final MessageSender messageSender;
    @Getter
    @Nullable
    private volatile MatchingEngine preperedMatchingEngine;

    public MatchingEngineLoader(EngineSnapshotManager engineSnapshotManager, MessageSender messageSender) {
        this.engineSnapshotManager = engineSnapshotManager;
        this.messageSender = messageSender;
        startRefreshPreparingMatchingEnginePeriodically();
    }

    private void startRefreshPreparingMatchingEnginePeriodically() {
        Executors.newScheduledThreadPool(1).scheduleWithFixedDelay(() -> {
            try {
                logger.info("reloading latest snapshot");
                preperedMatchingEngine = new MatchingEngine(engineSnapshotManager, messageSender);
                logger.info("done");
            } catch (Exception e) {
                logger.error("matching engine create error: {}", e.getMessage(), e);
            }
        }, 0, 1, TimeUnit.MINUTES);
    }
}
