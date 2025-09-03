package com.gitbitex.feed;

import com.alibaba.fastjson.JSON;
import com.gitbitex.feed.message.*;
import com.gitbitex.marketdata.entity.Candle;
import com.gitbitex.marketdata.orderbook.L2OrderBook;
import com.gitbitex.matchingengine.Account;
import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.Trade;
import com.gitbitex.matchingengine.message.*;
import com.gitbitex.stripexecutor.StripedExecutorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;

/*
🎯 Mục đích của FeedMessageListener
Đây là một listener chạy khi ứng dụng khởi động (@PostConstruct).
Nhiệm vụ chính:
Lắng nghe các kênh Redis pub/sub (order, account, trade, ticker, candle, l2_batch, orderBookLog).
Khi có message mới → parse JSON sang object tương ứng.
Chuyển đổi message nội bộ (từ Matching Engine, Redis) thành message “feed” cho client (WebSocket).
Dùng SessionManager để broadcast dữ liệu real-time đến client đã subscribe.
👉 Nói cách khác:
FeedMessageListener là cầu nối giữa backend events (engine, redis) và client WebSocket feed.
-------------------------------------------------------------------------------------------
Ví dụ
1. Người dùng A đặt lệnh BUY BTC-USDT.
2. Matching Engine xử lý → gửi event order và account lên Redis.
3. FeedMessageListener nhận event này → convert sang OrderFeedMessage + AccountFeedMessage.
4. SessionManager.broadcast(...) gửi tới đúng client WebSocket đã subscribe.
5. App/web của user A thấy ngay số dư thay đổi + order state real-time.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class FeedMessageListener {
    private final RedissonClient redissonClient;
    // Client để kết nối Redis, lắng nghe pub/sub messages

    private final SessionManager sessionManager;
    // Quản lý WebSocket sessions, dùng để broadcast message xuống client

    private final StripedExecutorService callbackExecutor =
            new StripedExecutorService(Runtime.getRuntime().availableProcessors());
    // Executor đặc biệt: đảm bảo các task có cùng "stripe key" (ví dụ userId)
    // được xử lý tuần tự -> tránh race condition khi cập nhật số dư / order
    @PostConstruct
    public void run() {
        // Khi app start, đăng ký listener cho các topic Redis

        // Lắng nghe topic "order"
        redissonClient.getTopic("order", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            // parse JSON string thành OrderMessage
            OrderMessage orderMessage = JSON.parseObject(msg, OrderMessage.class);

            /*
            callbackExecutor.execute(userId, runnable) = đưa công việc vào hàng đợi của user đó →
            đảm bảo mọi event liên quan đến user được xử lý theo đúng thứ tự, không bị race condition,
             trong khi vẫn cho phép xử lý song song giữa các user khác nhau.
             */
            callbackExecutor.execute(orderMessage.getOrder().getUserId(), () -> {
                // dùng userId làm stripe -> các event cùng user được xử lý tuần tự
                String channel = orderMessage.getOrder().getUserId() + "." + orderMessage.getOrder().getProductId() + ".order";
                // kênh WebSocket theo userId.productId.order
                sessionManager.broadcast(channel, orderFeedMessage(orderMessage));
                // gửi OrderFeedMessage cho client subscribe channel này
            });
        });
        // Lắng nghe topic "account"
        redissonClient.getTopic("account", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            AccountMessage accountMessage = JSON.parseObject(msg, AccountMessage.class);
            // parse JSON thành AccountMessage
            callbackExecutor.execute(accountMessage.getAccount().getUserId(), () -> {
                // stripe theo userId để giữ consistency số dư
                String channel = accountMessage.getAccount().getUserId() + "." + accountMessage.getAccount().getCurrency() + ".funds";
                // kênh WebSocket theo userId.currency.funds
                sessionManager.broadcast(channel, accountFeedMessage(accountMessage));
                // gửi AccountFeedMessage cho client -> update balance realtime
            });
        });
        /*
        Order / Account events → liên quan trực tiếp đến một userId. Nếu 2 event cùng user đến cùng lúc,
        cần đảm bảo xử lý theo thứ tự để số dư và trạng thái order không bị sai lệch -> dùng callbackExecutor
        Trade events → liên quan đến productId, không phải user.Một trade có thể ảnh hưởng đến nhiều user cùng lúc (taker + maker).
        Thông tin trade chỉ cần broadcast xuống kênh chung theo productId,Thứ tự trade đã được đảm bảo sẵn bởi matching engine.
        Vì vậy không cần serialize thêm bằng callbackExecutor.
         */
        redissonClient.getTopic("trade", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            TradeMessage tradeMessage = JSON.parseObject(msg, TradeMessage.class);
            String channel = tradeMessage.getTrade().getProductId() + ".match";
            sessionManager.broadcast(channel, matchMessage(tradeMessage));
        });

        redissonClient.getTopic("ticker", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            TickerMessage tickerMessage = JSON.parseObject(msg, TickerMessage.class);
            callbackExecutor.execute(tickerMessage.getProductId(), () -> {
                String channel = tickerMessage.getProductId() + ".ticker";
                sessionManager.broadcast(channel, tickerFeedMessage(tickerMessage));
            });
        });

        redissonClient.getTopic("candle", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            callbackExecutor.execute(() -> {
                Candle candle = JSON.parseObject(msg, Candle.class);
                String channel = candle.getProductId() + ".candle_" + candle.getGranularity() * 60;
                sessionManager.broadcast(channel, (candleMessage(candle)));
            });
        });

        redissonClient.getTopic("l2_batch", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            L2OrderBook l2OrderBook = JSON.parseObject(msg, L2OrderBook.class);
            callbackExecutor.execute(l2OrderBook.getProductId(), () -> {
                String channel = l2OrderBook.getProductId() + ".level2";
                sessionManager.broadcast(channel, l2OrderBook);
            });
        });

        redissonClient.getTopic("orderBookLog", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            OrderBookMessage message = JSON.parseObject(msg, OrderBookMessage.class);
            callbackExecutor.execute(message.getProductId(), () -> {
                switch (message.getType()) {
                    case ORDER_RECEIVED:
                        OrderReceivedMessage orderReceivedMessage = JSON.parseObject(msg, OrderReceivedMessage.class);
                        sessionManager.broadcast(orderReceivedMessage.getProductId() + ".full",
                                (orderReceivedMessage(orderReceivedMessage)));
                        break;
                    case ORDER_OPEN:
                        OrderOpenMessage orderOpenMessage = JSON.parseObject(msg, OrderOpenMessage.class);
                        sessionManager.broadcast(orderOpenMessage.getProductId() + ".full",
                                (orderOpenMessage(orderOpenMessage)));
                        break;
                    case ORDER_DONE:
                        OrderDoneMessage orderDoneMessage = JSON.parseObject(msg, OrderDoneMessage.class);
                        sessionManager.broadcast(orderDoneMessage.getProductId() + ".full",
                                (orderDoneMessage(orderDoneMessage)));
                        break;
                    default:
                }
            });
        });
    }

    private OrderReceivedFeedMessage orderReceivedMessage(OrderReceivedMessage log) {
        OrderReceivedFeedMessage message = new OrderReceivedFeedMessage();
        message.setProductId(log.getProductId());
        message.setTime(log.getTime().toInstant().toString());
        message.setSequence(log.getSequence());
        message.setOrderId(log.getOrderId());
        message.setSize(log.getSize().stripTrailingZeros().toPlainString());
        message.setPrice(log.getPrice() != null ? log.getPrice().stripTrailingZeros().toPlainString() : null);
        message.setFunds(log.getFunds() != null ? log.getFunds().stripTrailingZeros().toPlainString() : null);
        message.setSide(log.getSide().name().toUpperCase());
        message.setOrderType(log.getType().name().toUpperCase());
        return message;
    }

    private OrderMatchFeedMessage matchMessage(TradeMessage tradeMessage) {
        Trade trade = tradeMessage.getTrade();
        OrderMatchFeedMessage message = new OrderMatchFeedMessage();
        message.setTradeId(trade.getSequence());
        message.setSequence(trade.getSequence());
        message.setTakerOrderId(trade.getTakerOrderId());
        message.setMakerOrderId(trade.getMakerOrderId());
        message.setTime(trade.getTime().toInstant().toString());
        message.setProductId(trade.getProductId());
        message.setSize(trade.getSize().stripTrailingZeros().toPlainString());
        message.setPrice(trade.getPrice().stripTrailingZeros().toPlainString());
        message.setSide(trade.getSide().name().toLowerCase());
        return message;
    }

    private OrderOpenFeedMessage orderOpenMessage(OrderOpenMessage log) {
        OrderOpenFeedMessage message = new OrderOpenFeedMessage();
        message.setSequence(log.getSequence());
        message.setTime(log.getTime().toInstant().toString());
        message.setProductId(log.getProductId());
        message.setPrice(log.getPrice().stripTrailingZeros().toPlainString());
        message.setSide(log.getSide().name().toLowerCase());
        message.setRemainingSize(log.getRemainingSize().toPlainString());
        return message;
    }

    private OrderDoneFeedMessage orderDoneMessage(OrderDoneMessage log) {
        OrderDoneFeedMessage message = new OrderDoneFeedMessage();
        message.setSequence(log.getSequence());
        message.setTime(log.getTime().toInstant().toString());
        message.setProductId(log.getProductId());
        if (log.getPrice() != null) {
            message.setPrice(log.getPrice().stripTrailingZeros().toPlainString());
        }
        message.setSide(log.getSide().name().toLowerCase());
        //message.setReason(log.getDoneReason().name().toUpperCase());
        if (log.getRemainingSize() != null) {
            message.setRemainingSize(log.getRemainingSize().stripTrailingZeros().toPlainString());
        }
        return message;
    }

    private CandleFeedMessage candleMessage(Candle candle) {
        CandleFeedMessage message = new CandleFeedMessage();
        message.setProductId(candle.getProductId());
        message.setGranularity(candle.getGranularity());
        message.setTime(candle.getTime());
        message.setOpen(candle.getOpen().stripTrailingZeros().toPlainString());
        message.setClose(candle.getClose().stripTrailingZeros().toPlainString());
        message.setHigh(candle.getHigh().stripTrailingZeros().toPlainString());
        message.setLow(candle.getLow().stripTrailingZeros().toPlainString());
        message.setVolume(candle.getVolume().stripTrailingZeros().toPlainString());
        return message;
    }

    private OrderFeedMessage orderFeedMessage(OrderMessage orderMessage) {
        Order order = orderMessage.getOrder();
        OrderFeedMessage message = new OrderFeedMessage();
        message.setUserId(order.getUserId());
        message.setProductId(order.getProductId());
        message.setId(order.getId());
        message.setPrice(order.getPrice().stripTrailingZeros().toPlainString());
        message.setSize(order.getSize().stripTrailingZeros().toPlainString());
        message.setFunds(order.getFunds().stripTrailingZeros().toPlainString());
        message.setSide(order.getSide().name().toLowerCase());
        message.setOrderType(order.getType().name().toLowerCase());
        message.setCreatedAt(order.getTime().toInstant().toString());
        //message.setFillFees(
        //       order.getFillFees() != null ? order.getFillFees().stripTrailingZeros().toPlainString() : "0");
        message.setFilledSize(order.getSize().subtract(order.getRemainingSize()).stripTrailingZeros().toPlainString());
        message.setExecutedValue(order.getFunds().subtract(order.getRemainingFunds()).stripTrailingZeros().toPlainString());
        message.setStatus(order.getStatus().name().toLowerCase());
        return message;
    }

    private AccountFeedMessage accountFeedMessage(AccountMessage accountMessage) {
        Account account = accountMessage.getAccount();
        AccountFeedMessage accountFeedMessage = new AccountFeedMessage();
        accountFeedMessage.setUserId(account.getUserId());
        accountFeedMessage.setCurrencyCode(account.getCurrency());
        accountFeedMessage.setAvailable(account.getAvailable().stripTrailingZeros().toPlainString());
        accountFeedMessage.setHold(account.getHold().stripTrailingZeros().toPlainString());
        return accountFeedMessage;
    }

    private TickerFeedMessage tickerFeedMessage(TickerMessage ticker) {
        TickerFeedMessage tickerFeedMessage = new TickerFeedMessage();
        tickerFeedMessage.setProductId(ticker.getProductId());
        tickerFeedMessage.setTradeId(ticker.getTradeId());
        tickerFeedMessage.setSequence(ticker.getSequence());
        tickerFeedMessage.setTime(ticker.getTime().toInstant().toString());
        tickerFeedMessage.setPrice(ticker.getPrice().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setSide(ticker.getSide().name().toLowerCase());
        tickerFeedMessage.setLastSize(ticker.getLastSize().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setClose24h(ticker.getClose24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setOpen24h(ticker.getOpen24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setHigh24h(ticker.getHigh24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setLow24h(ticker.getLow24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setVolume24h(ticker.getVolume24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setVolume30d(ticker.getVolume30d().stripTrailingZeros().toPlainString());
        return tickerFeedMessage;
    }

}
