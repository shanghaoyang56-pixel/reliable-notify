package com.reliable.notify.common;

/**
 * 文本处理的零碎工具
 */
public final class TextUtils {

    private TextUtils() {
    }

    /**
     * 截断到 maxLength 个字符。数据库里的 fail_reason、detail 列有长度上限，异常信息可能很长
     */
    public static String truncate(String text, int maxLength) {
        if (text == null) {
            return "";
        }
        return text.length() <= maxLength ? text : text.substring(0, maxLength - 3) + "...";
    }
}
