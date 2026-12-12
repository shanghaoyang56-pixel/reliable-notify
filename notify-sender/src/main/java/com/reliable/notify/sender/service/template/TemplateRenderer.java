package com.reliable.notify.sender.service.template;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 把模板里的 ${var} 占位符替换成实际值
 */
@Component
public class TemplateRenderer {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z0-9_]+)}");

    /**
     * @param template 模板文本，例如「您好 ${name}」
     * @param params   变量值
     * @return 渲染结果
     * @throws TemplateRenderException 模板里用到了某个变量，但 params 里没有
     */
    public String render(String template, Map<String, Object> params) {
        if (template == null || template.isEmpty()) {
            return "";
        }
        Matcher matcher = PLACEHOLDER.matcher(template);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String name = matcher.group(1);
            if (params == null || !params.containsKey(name)) {
                throw new TemplateRenderException("模板变量缺失：" + name);
            }
            Object value = params.get(name);
            // quoteReplacement：变量值里的 $ 和 \ 是普通字符，不能再被当成正则替换语法解释一次
            matcher.appendReplacement(result, Matcher.quoteReplacement(value != null ? String.valueOf(value) : ""));
        }
        matcher.appendTail(result);
        return result.toString();
    }
}
