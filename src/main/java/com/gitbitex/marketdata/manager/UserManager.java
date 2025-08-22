package com.gitbitex.marketdata.manager;

import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;
import org.springframework.util.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component // Đánh dấu class này là một Spring Bean để Spring quản lý
@RequiredArgsConstructor // Tự động sinh constructor cho các field final
public class UserManager {
    private final UserRepository userRepository;     // Truy cập DB bảng User
    private final RedissonClient redissonClient;     // Client kết nối Redis (dùng để lưu token)
    private final AccountManager accountManager;     // Quản lý logic liên quan đến Account

    public User createUser(String email, String password) {
        // kiểm tra email đã tồn tại chưa
        User user = userRepository.findByEmail(email);
        if (user != null) {
            throw new RuntimeException("duplicate email address"); // nếu có rồi thì throw lỗi
        }

        // tạo user mới
        user = new User();
        user.setId(UUID.randomUUID().toString()); // sinh id ngẫu nhiên dạng UUID
        user.setEmail(email);
        user.setPasswordSalt(UUID.randomUUID().toString()); // sinh salt cho password
        user.setPasswordHash(encryptPassword(password, user.getPasswordSalt())); // hash password + salt
        userRepository.save(user); // lưu vào DB
        return user;
    }

    public String generateAccessToken(User user, String sessionId) {
        // accessToken gồm: userId + sessionId + secret
        String accessToken = user.getId() + ":" + sessionId + ":" + generateAccessTokenSecret(user);
        // lưu token vào Redis, giá trị chỉ là ngày hiện tại, TTL 14 ngày
        redissonClient.getBucket(redisKeyForAccessToken(accessToken))
                .set(new Date().toString(), 14, TimeUnit.DAYS);
        return accessToken; // trả về token cho client
    }

    public void deleteAccessToken(String accessToken) {
        // xóa accessToken trong Redis
        redissonClient.getBucket(redisKeyForAccessToken(accessToken)).delete();
    }

    public User getUserByAccessToken(String accessToken) {
        if (accessToken == null) {
            return null;
        }

        // lấy value trong Redis dựa vào token
        Object val = redissonClient.getBucket(redisKeyForAccessToken(accessToken)).get();
        if (val == null) {
            return null; // token không tồn tại hoặc hết hạn
        }

        // accessToken phải có 3 phần (userId : sessionId : secret)
        String[] parts = accessToken.split(":");
        if (parts.length != 3) {
            return null;
        }

        String userId = parts[0]; // lấy userId từ token
        User user = userRepository.findByUserId(userId); // tìm user trong DB
        if (user == null) {
            return null;
        }

        // kiểm tra lại secret trong token có đúng với user không
        if (!parts[2].equals(generateAccessTokenSecret(user))) {
            return null;
        }
        return user; // hợp lệ -> trả về user
    }

    public User getUser(String email, String password) {
        // lấy user theo email
        User user = userRepository.findByEmail(email);
        if (user == null) {
            return null;
        }

        // kiểm tra password hash có khớp không
        if (user.getPasswordHash().equals(encryptPassword(password, user.getPasswordSalt()))) {
            return user;
        }
        return null; // sai password
    }

    // Hàm hash password + salt bằng MD5
    private String encryptPassword(String password, String saltKey) {
        return DigestUtils.md5DigestAsHex((password + saltKey).getBytes(StandardCharsets.UTF_8));
    }

    // Sinh secret dùng trong accessToken dựa trên id + email + passwordHash
    private String generateAccessTokenSecret(User user) {
        String key = user.getId() + user.getEmail() + user.getPasswordHash();
        return DigestUtils.md5DigestAsHex(key.getBytes(StandardCharsets.UTF_8));
    }

    // Sinh key Redis để lưu token (prefix "token.")
    private String redisKeyForAccessToken(String accessToken) {
        return "token." + accessToken;
    }
}

