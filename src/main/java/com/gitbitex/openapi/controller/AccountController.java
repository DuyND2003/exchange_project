// File: src/main/java/com/gitbitex/openapi/controller/AccountController.java
package com.gitbitex.openapi.controller;

import com.gitbitex.marketdata.entity.AccountEntity;
import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.manager.AccountManager;
import com.gitbitex.openapi.model.AccountDto;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class AccountController {
    private final AccountManager accountManager;

    @GetMapping("/accounts")
    public List<AccountDto> getAccounts(@RequestParam(name = "currency") List<String> currencies, // nhận danh sách mã tiền tệ cần truy vấn
                                        @RequestAttribute(required = false) User currentUser) {   // user đã được inject từ filter/interceptor
        if (currentUser == null) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED); // chưa đăng nhập -> 401
        }

        List<AccountEntity> accounts = accountManager.getAccounts(currentUser.getId()); // lấy toàn bộ tài khoản của user

        // Tạo map {currency -> account} để tra cứu O(1) theo mã tiền tệ
        Map<String, AccountEntity> accountByCurrency = accounts.stream()
                .collect(Collectors.toMap(AccountEntity::getCurrency, x -> x));

        List<AccountDto> accountDtoList = new ArrayList<>();
        for (String currency : currencies) { // trả về đúng thứ tự và đúng các currency client yêu cầu
            AccountEntity account = accountByCurrency.get(currency);
            if (account != null) {
                accountDtoList.add(accountDto(account)); // có tài khoản -> map sang DTO
            } else {
                // Không có tài khoản cho currency này -> trả về số dư mặc định "0"
                AccountDto accountDto = new AccountDto();
                accountDto.setCurrency(currency);
                accountDto.setAvailable("0"); // available mặc định
                accountDto.setHold("0");      // hold mặc định
                accountDtoList.add(accountDto);
            }
        }
        return accountDtoList; // luôn trả list có cùng kích thước với tham số currencies
    }

    private AccountDto accountDto(AccountEntity account) {
        AccountDto accountDto = new AccountDto();
        accountDto.setId(account.getId());
        accountDto.setCurrency(account.getCurrency());
        // BigDecimal -> String; nếu null thì fallback "0" để tránh NPE và thống nhất định dạng JSON
        accountDto.setAvailable(account.getAvailable() != null ? account.getAvailable().toPlainString() : "0");
        accountDto.setHold(account.getHold() != null ? account.getHold().toPlainString() : "0");
        return accountDto;
    }
}
