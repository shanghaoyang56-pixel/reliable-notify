package com.reliable.notify.common;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Objects;

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(ServiceException.class)
    public ResponseEntity<CommonResult<Void>> serviceExceptionHandler(ServiceException ex) {
        if (ex.getCode() == ErrorCode.OVERLOADED.getCode()) {
            return ResponseEntity.status(429).header("Retry-After", "5")
                    .body(CommonResult.error(ex.getCode(), ex.getMessage()));
        }
        log.warn("[serviceExceptionHandler][业务异常：code = {}，msg = {}]", ex.getCode(), ex.getMessage());
        return ResponseEntity.status(ex.getCode())
                .body(CommonResult.error(ex.getCode(), ex.getMessage()));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<CommonResult<Void>> methodArgumentNotValidExceptionHandler(MethodArgumentNotValidException ex) {
        // 只返回第一条字段错误，够定位问题
        String msg = ex.getBindingResult().getFieldErrors().stream()
                .map(FieldError::getDefaultMessage)
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(ErrorCode.BAD_REQUEST.getMsg());
        return ResponseEntity.badRequest().body(CommonResult.error(ErrorCode.BAD_REQUEST.getCode(), msg));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<CommonResult<Void>> exceptionHandler(Exception ex) {
        log.error("[exceptionHandler][未捕获异常]", ex);
        return ResponseEntity.internalServerError()
                .body(CommonResult.error(ErrorCode.INTERNAL_ERROR.getCode(), ErrorCode.INTERNAL_ERROR.getMsg()));
    }
}
