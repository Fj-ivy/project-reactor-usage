package com.ivy.rp.demo.pressure;

/**
 * 背压处理，放置生产与消费者之间处理速度不匹配导致溢出或者处理失败
 */
public class OnPressExample {
    // 1. onBackPressureBuffer 下游无法处理时，将缓存
    // 2. onBackPressureDrop 下游无法处理时，将丢弃
    // 3. onBackPressureLast 下游无法处理时，仅发最新数据
    // 4. onBackPressureError 下游无法处理时，将报错
}
