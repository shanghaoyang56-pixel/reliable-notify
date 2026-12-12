package com.reliable.notify.sender.service.template;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TemplateRendererTest {

    private final TemplateRenderer renderer = new TemplateRenderer();

    @Test
    public void testRender() {
        String result = renderer.render("您好 ${name}，您有 ${count} 条提醒",
                Map.of("name", "张三", "count", 3));

        assertEquals("您好 张三，您有 3 条提醒", result);
    }

    @Test
    public void testRenderSameVariableTwice() {
        assertEquals("张三，再次提醒 张三", renderer.render("${name}，再次提醒 ${name}", Map.of("name", "张三")));
    }

    @Test
    public void testRenderIgnoresUnusedParams() {
        assertEquals("您好 张三", renderer.render("您好 ${name}", Map.of("name", "张三", "unused", "用不到的变量")));
    }

    @Test
    public void testRenderSpecialCharactersInValue() {
        // 变量值里的 $、\、${name} 都只是普通字符：不能被当成正则替换语法，也不能被二次展开
        String value = "专利A$100\\b ${name} [重要]";

        String result = renderer.render("标题：${title}", Map.of("title", value));

        assertEquals("标题：" + value, result);
    }

    @Test
    public void testRenderMissingVariable() {
        TemplateRenderException ex = assertThrows(TemplateRenderException.class,
                () -> renderer.render("专利 ${patentName} 将于 ${dueDate} 到期", Map.of("patentName", "某种电池")));

        // 报错里要带上缺的是哪个变量
        assertTrue(ex.getMessage().contains("dueDate"));
        // 模板变量缺失是「改好之前重试多少次都一样」的错误，所以不可重试
        assertFalse(ex.isRetryable());
    }

    @Test
    public void testRenderNullValueAsEmpty() {
        Map<String, Object> params = new HashMap<>();
        params.put("name", null);

        assertEquals("您好 ", renderer.render("您好 ${name}", params));
    }

    @Test
    public void testRenderEmptyTemplate() {
        // 短信模板没有标题，存的是空串
        assertEquals("", renderer.render("", Map.of()));
        assertEquals("", renderer.render(null, Map.of()));
    }
}
