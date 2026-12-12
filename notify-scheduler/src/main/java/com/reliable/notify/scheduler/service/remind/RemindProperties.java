package com.reliable.notify.scheduler.service.remind;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * 定时提醒的配置，启动时从 application.yml 读入
 */
@Component
@ConfigurationProperties(prefix = "notify.remind")
public class RemindProperties {

    /**
     * 提前几天提醒。例如 1, 7, 30 表示到期前 30 天、7 天、1 天各提醒一次
     */
    private List<Integer> aheadDays = new ArrayList<>(List.of(1, 7, 30));

    /**
     * 用哪些模板提醒。邮件模板发给负责人邮箱，短信模板发给负责人手机号
     */
    private List<String> templates = new ArrayList<>(List.of("PATENT_FEE_DUE_EMAIL", "PATENT_FEE_DUE_SMS"));

    /**
     * 一批取多少条年费记录
     */
    private int batchSize = 100;

    public List<Integer> getAheadDays() {
        return aheadDays;
    }

    public void setAheadDays(List<Integer> aheadDays) {
        this.aheadDays = aheadDays;
    }

    public List<String> getTemplates() {
        return templates;
    }

    public void setTemplates(List<String> templates) {
        this.templates = templates;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    /**
     * 提醒节点从小到大排好，并且去掉不合法的（小于 1 天的）。扫描时用它找「离今天最近、已经到点」的那个节点
     */
    public List<Integer> sortedAheadDays() {
        List<Integer> sorted = aheadDays.stream().filter(days -> days != null && days > 0).sorted().toList();
        if (sorted.isEmpty()) {
            throw new IllegalStateException("notify.remind.ahead-days 至少要配一个大于 0 的天数");
        }
        return sorted;
    }
}
