package com.reliable.notify.scheduler.service.remind;

import com.reliable.notify.common.vo.PatentFeeCreateReqVO;
import com.reliable.notify.common.vo.RemindScanResult;

public interface RemindService {

    /**
     * 扫描一次到期提醒：给每条「到了提醒节点」的年费记录生成通知请求。
     * 多个实例同时调用时，只有拿到分布式锁的那个会真的扫描
     *
     * @return 这次扫描的统计
     */
    RemindScanResult scan();

    /**
     * 新增一条专利年费记录（演示用的业务数据）
     *
     * @return 新记录的 ID
     * @throws com.reliable.notify.common.ServiceException 参数不合法，或者专利号已存在
     */
    Long addPatentFee(PatentFeeCreateReqVO reqVO);
}
