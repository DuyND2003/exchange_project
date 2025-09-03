package com.gitbitex.openapi.controller;

import com.gitbitex.marketdata.entity.Candle;
import com.gitbitex.marketdata.entity.ProductEntity;
import com.gitbitex.marketdata.entity.TradeEntity;
import com.gitbitex.marketdata.orderbook.OrderBookSnapshotManager;
import com.gitbitex.marketdata.repository.CandleRepository;
import com.gitbitex.marketdata.repository.ProductRepository;
import com.gitbitex.marketdata.repository.TradeRepository;
import com.gitbitex.openapi.model.PagedList;
import com.gitbitex.openapi.model.ProductDto;
import com.gitbitex.openapi.model.TradeDto;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.BeanUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * ProductController
 *
 * REST API cho thông tin sản phẩm (cặp giao dịch) và dữ liệu thị trường.
 *
 * Endpoint chính:
 * - GET /api/products
 *   → Danh sách các sản phẩm (trading pairs) hiện có.
 *
 * - GET /api/products/{productId}/trades
 *   → Lấy 50 giao dịch (Trade) gần nhất của một sản phẩm.
 *
 * - GET /api/products/{productId}/candles?granularity=&limit=
 *   → Lấy dữ liệu nến (OHLCV) theo khung thời gian (granularity).
 *   → Trả về dạng list [time, low, high, open, close, volume].
 *
 * - GET /api/products/{productId}/book?level=
 *   → Lấy snapshot order book theo level:
 *     + level=1 → L1 (best bid/ask).
 *     + level=2 → L2 (depth snapshot từ Redis batch).
 *     + level=3 → L3 (chi tiết từng order).
 *
 * Ý nghĩa:
 * - Đây là API công khai để trader và UI client lấy dữ liệu thị trường.
 * - Kết hợp dữ liệu từ DB (Trade, Candle, ProductEntity) và từ Redis snapshot (OrderBook).
 * - Cung cấp nguồn dữ liệu cho biểu đồ giá, order book và lịch sử giao dịch.
 */

@RestController()
@RequiredArgsConstructor
public class ProductController {
    private final OrderBookSnapshotManager orderBookSnapshotManager;
    private final ProductRepository productRepository;
    private final TradeRepository tradeRepository;
    private final CandleRepository candleRepository;

    @GetMapping("/api/products")
    public List<ProductDto> getProducts() {
        List<ProductEntity> products = productRepository.findAll();
        return products.stream().map(this::productDto).collect(Collectors.toList());
    }

    @GetMapping("/api/products/{productId}/trades")
    public List<TradeDto> getProductTrades(@PathVariable String productId) {
        List<TradeEntity> trades = tradeRepository.findByProductId(productId, 50);
        return trades.stream().map(this::tradeDto).collect(Collectors.toList());
    }

    @GetMapping("/api/products/{productId}/candles")
    public List<List<Object>> getProductCandles(@PathVariable String productId, @RequestParam int granularity,
                                                @RequestParam(defaultValue = "1000") int limit) {
        PagedList<Candle> candlePage = candleRepository.findAll(productId, granularity / 60, 1, limit);

        //[
        //    [ time, low, high, open, close, volume ],
        //    [ 1415398768, 0.32, 4.2, 0.35, 4.2, 12.3 ],
        //]
        List<List<Object>> lines = new ArrayList<>();
        candlePage.getItems().forEach(x -> {
            List<Object> line = new ArrayList<>();
            line.add(x.getTime());
            line.add(x.getLow().stripTrailingZeros());
            line.add(x.getHigh().stripTrailingZeros());
            line.add(x.getOpen().stripTrailingZeros());
            line.add(x.getClose().stripTrailingZeros());
            line.add(x.getVolume().stripTrailingZeros());
            lines.add(line);
        });
        return lines;
    }

    @GetMapping("/api/products/{productId}/book")
    public Object getProductBook(@PathVariable String productId, @RequestParam(defaultValue = "2") int level) {
        return switch (level) {
            case 1 -> orderBookSnapshotManager.getL1OrderBook(productId);
            case 2 -> orderBookSnapshotManager.getL2BatchOrderBook(productId);
            case 3 -> orderBookSnapshotManager.getL3OrderBook(productId);
            default -> null;
        };
    }

    private ProductDto productDto(ProductEntity product) {
        ProductDto productDto = new ProductDto();
        BeanUtils.copyProperties(product, productDto);
        productDto.setId(product.getId());
        productDto.setQuoteIncrement(String.valueOf(product.getQuoteIncrement()));
        return productDto;
    }

    private TradeDto tradeDto(TradeEntity trade) {
        TradeDto tradeDto = new TradeDto();
        tradeDto.setSequence(trade.getSequence());
        tradeDto.setTime(trade.getTime().toInstant().toString());
        tradeDto.setPrice(trade.getPrice().toPlainString());
        tradeDto.setSize(trade.getSize().toPlainString());
        tradeDto.setSide(trade.getSide().name().toLowerCase());
        return tradeDto;
    }
}
