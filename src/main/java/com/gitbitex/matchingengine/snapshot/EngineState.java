package com.gitbitex.matchingengine.snapshot;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;
/**
 * EngineState
 * Trạng thái snapshot của Matching Engine.
 * Ghi lại offset, sequence và mapping trade/order/orderBook cho từng product.
 * Dùng bởi EngineSnapshotManager để khôi phục state sau khi restart/rebalance.
 */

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
