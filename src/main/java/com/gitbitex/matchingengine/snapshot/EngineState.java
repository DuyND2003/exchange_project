package com.gitbitex.matchingengine.snapshot;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;
// EngineState: lưu checkpoint xử lý của Matching Engine
// - commandOffset, messageOffset, messageSequence: biết engine đã xử lý đến đâu trong Kafka
// - tradeSequences, orderSequences, orderBookSequences: theo dõi sequence từng loại dữ liệu
// -> Mục đích: khôi phục trạng thái khi restart, tránh xử lý trùng lặp hoặc mất dữ liệu

@Getter
@Setter
public class EngineState {
    private String id = "default";
    private Long commandOffset;
    private Long messageOffset;
    private Long messageSequence;
    private Map<String, Long> tradeSequences = new HashMap<>();
    private Map<String, Long> orderSequences = new HashMap<>();
    private Map<String, Long> orderBookSequences = new HashMap<>();
}
