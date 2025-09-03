package com.gitbitex.openapi;

import com.gitbitex.exception.ServiceException;
import com.gitbitex.openapi.model.ErrorMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.support.RequestContext;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

/**
 * @author lingqingwan
 */
/**
 * Global Exception Handler cho toàn bộ ứng dụng Web.
 *
 * - @ControllerAdvice: Spring sẽ tự động scan và áp dụng class này
 *   cho tất cả controller, để xử lý exception ở một nơi tập trung.
 * - @Slf4j: Lombok sinh logger để log error.
 *
 * Nhiệm vụ:
 * - Bắt các loại exception phổ biến (Exception, ServiceException, Validation, ResponseStatusException).
 * - Log lỗi chi tiết.
 * - Trả về object ErrorMessage (JSON) cho client thay vì stacktrace.
 *
 * Ưu điểm:
 * - Giúp response API đồng nhất khi có lỗi.
 * - Tránh lộ stacktrace nội bộ ra ngoài.
 */
@ControllerAdvice
@Slf4j
public class ExceptionAdvise {
    // Bắt tất cả exception chưa được xử lý
    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)  // HTTP 500
    @ExceptionHandler(Exception.class)
    @ResponseBody
    public ErrorMessage handleException(Exception e) {
        logger.error("http error", e);   // log toàn bộ stacktrace

        return new ErrorMessage(e.getMessage());    // trả về message chung
    }
    // Bắt lỗi business ServiceException (custom)
    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)
    @ExceptionHandler(ServiceException.class)
    @ResponseBody
    public ErrorMessage handleException(ServiceException e, RequestContext request) {
        logger.error("http error: {} {} {}", e.getCode(), e.getMessage(), request.getRequestUri());
        // Trả về code lỗi (enum) để client nhận diện
        return new ErrorMessage(e.getCode().name());
    }

    // Bắt lỗi validate @Valid (Spring tự ném MethodArgumentNotValidException)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    @ExceptionHandler(MethodArgumentNotValidException.class)
    @ResponseBody
    public ErrorMessage handleException(MethodArgumentNotValidException e) {
        logger.error("http error", e);
        // Gom tất cả lỗi field validation thành chuỗi
        StringBuilder sb = new StringBuilder();
        e.getFieldErrors().forEach(x -> {
            sb.append(x.getField()).append(":").append(x.getDefaultMessage()).append("\n");
        });
        return new ErrorMessage(sb.toString());
    }
    // Bắt lỗi validate @Valid (Spring tự ném MethodArgumentNotValidException)

    @ExceptionHandler(ResponseStatusException.class)
    @ResponseBody
    public ErrorMessage handleException(ResponseStatusException e, HttpServletRequest request,
                                        HttpServletResponse response) {
        logger.error("http error: {} {}", e.getMessage(), request.getRequestURI());

        // set status theo exception
        response.setStatus(e.getStatus().value());
        return new ErrorMessage(e.getMessage());
    }
}
