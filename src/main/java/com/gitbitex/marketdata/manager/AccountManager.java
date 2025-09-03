package com.gitbitex.marketdata.manager;

import com.gitbitex.marketdata.entity.AccountEntity;
import com.gitbitex.marketdata.repository.AccountRepository;
import com.gitbitex.marketdata.repository.BillRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.List;
/**
 * AccountManager
 *
 * Layer: Domain Service (Business Logic Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý các tài khoản (AccountEntity) của user.
 * - Làm việc trực tiếp với AccountRepository để đọc/ghi dữ liệu xuống DB.
 * - Ghi log và đo thời gian khi lưu dữ liệu để theo dõi hiệu năng.
 *
 * Hành vi:
 * - getAccounts(userId): Lấy toàn bộ tài khoản của một user.
 * - saveAll(accounts): Lưu nhiều account xuống DB (insert/update).
 *      + Bỏ qua nếu danh sách rỗng (tránh query DB không cần thiết).
 *      + Đo thời gian thực thi, ghi log số bản ghi đã lưu.
 *
 * Thành phần sử dụng:
 * - Bootstrap: chạy AccountPersistenceThread để đồng bộ account từ engine sang DB.
 * - FeedMessageListener: lắng nghe sự kiện account và có thể cập nhật thông qua manager này.
 * - AdminController: khi admin nạp tiền (deposit) → tạo command → cập nhật account qua AccountManager.
 *
 * => Đây là dịch vụ trung gian quản lý tài khoản user, đứng giữa Repository (data access) và luồng xử lý logic,
 *    giúp đảm bảo việc đọc/ghi dữ liệu nhanh, có kiểm soát và log phục vụ giám sát hiệu năng.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AccountManager {
    private final AccountRepository accountRepository;
    private final BillRepository billRepository;

    public List<AccountEntity> getAccounts(String userId) {
        return accountRepository.findAccountsByUserId(userId);
    }

    /**
     * Lưu một tập các AccountEntity xuống DB.
     * - Thoát sớm nếu không có gì để lưu (tránh hit DB).
     * - Đo thời gian thao tác để theo dõi hiệu năng.
     * - Ghi log số bản ghi đã lưu cùng thời lượng thực thi (ms).
     *
     * @param accounts tập các tài khoản cần lưu (insert/update tuỳ repository)
     */
    public void saveAll(Collection<AccountEntity> accounts) {
        // (Bảo vệ null) Nếu không có dữ liệu hoặc danh sách rỗng thì không làm gì
        if (accounts.isEmpty()) {
            return;
        }

        long t1 = System.currentTimeMillis();
        accountRepository.saveAll(accounts);
        logger.info("saved {} account(s) ({}ms)", accounts.size(), System.currentTimeMillis() - t1);
    }
}
