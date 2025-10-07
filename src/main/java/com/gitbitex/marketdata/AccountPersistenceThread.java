package com.gitbitex.marketdata;

import com.alibaba.fastjson.JSON;
import com.gitbitex.AppProperties;
import com.gitbitex.marketdata.entity.AccountEntity;
import com.gitbitex.marketdata.manager.AccountManager;
import com.gitbitex.matchingengine.Account;
import com.gitbitex.matchingengine.message.AccountMessage;
import com.gitbitex.matchingengine.message.Message;
import com.gitbitex.middleware.kafka.KafkaConsumerThread;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * là một thread chuyên xử lý việc lưu trữ và phát tán dữ liệu tài khoản (Account) trong hệ thống sàn giao dịch.
 * 🧩 đọc dữ liệu từ Kafka,
 * 💾 lưu thông tin tài khoản vào database,
 * 📡 publish thông tin cập nhật qua Redis để cập nhật realtime cho frontend.
 * Thread nền đọc message từ Kafka topic (matching-engine output).
 * Implement ConsumerRebalanceListener: lắng nghe khi Kafka phân vùng (partition) bị gán hoặc thu hồi (dù ở đây không làm gì đặc biệt).
 */
@Slf4j
public class AccountPersistenceThread extends KafkaConsumerThread<String, Message> implements ConsumerRebalanceListener {
    private final AccountManager accountManager;
    private final AppProperties appProperties;
    private final RTopic accountTopic;

    public AccountPersistenceThread(KafkaConsumer<String, Message> consumer, AccountManager accountManager,
                                    RedissonClient redissonClient,
                                    AppProperties appProperties) {
        // Truyền Kafka consumer vào super() (KafkaConsumerThread cha).
        super(consumer, logger);
        this.accountManager = accountManager;
        this.appProperties = appProperties;
        // Khởi tạo Redis topic "account" — nơi sẽ publish thông tin balance update.
        this.accountTopic = redissonClient.getTopic("account", StringCodec.INSTANCE);
    }

    /**
     * Callback Kafka: hiện không dùng (để trống).
     * Thường dùng để reset offset hoặc load lại trạng thái khi rebalance partition.
     */
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> collection) {

    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> collection) {

    }

    /**
     * Gọi khi thread khởi động.
     * Đăng ký Kafka topic được khai báo trong application.yml, ví dụ:
     */
    @Override
    protected void doSubscribe() {
        consumer.subscribe(Collections.singletonList(appProperties.getMatchingEngineMessageTopic()), this);
    }

    /**
     * Mỗi 5 giây, Kafka consumer đọc batch message từ topic.
     * Chuẩn bị accounts map để batch-save vào DB sau.
     */
    @Override
    protected void doPoll() {
        var records = consumer.poll(Duration.ofSeconds(5));
        Map<String, AccountEntity> accounts = new HashMap<>();

        // Lặp qua từng message trong Kafka batch.
        records.forEach(x -> {
            Message message = x.value();
            if (message instanceof AccountMessage accountMessage) { // Nếu message là AccountMessage:
                AccountEntity accountEntity = accountEntity(accountMessage);
                accounts.put(accountEntity.getId(), accountEntity);  // Đưa vào map (để lưu batch).
                accountTopic.publishAsync(JSON.toJSONString(accountMessage)); // Publish lên Redis topic "account" để feed realtime (qua FeedMessageListener).
            }
        });
        // Lưu tất cả các account vừa thay đổi vào DB (MongoDB hoặc MySQL).
        accountManager.saveAll(accounts.values());

        // Đánh dấu rằng batch này đã xử lý xong → Kafka không gửi lại những message này nữa.
        consumer.commitAsync();
    }

    // Hàm chuyển đổi AccountMessage → AccountEntity
    private AccountEntity accountEntity(AccountMessage message) {
        Account account = message.getAccount();
        AccountEntity accountEntity = new AccountEntity();
        accountEntity.setId(account.getUserId() + "-" + account.getCurrency());
        accountEntity.setUserId(account.getUserId());
        accountEntity.setCurrency(account.getCurrency());
        accountEntity.setAvailable(account.getAvailable());
        accountEntity.setHold(account.getHold());
        return accountEntity;
    }
}



