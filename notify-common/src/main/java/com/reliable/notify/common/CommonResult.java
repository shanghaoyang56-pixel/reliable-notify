package com.reliable.notify.common;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Schema(description = "统一响应")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CommonResult<T> {

    @Schema(description = "业务码：0 成功；失败时和 HTTP 状态码一致，例如 409", example = "0")
    private Integer code;

    @Schema(description = "提示信息", example = "ok")
    private String msg;

    @Schema(description = "数据，失败时为空")
    private T data;

    public static <T> CommonResult<T> success(T data) {
        return new CommonResult<>(0, "ok", data);
    }

    public static <T> CommonResult<T> error(int code, String msg) {
        return new CommonResult<>(code, msg, null);
    }
}
