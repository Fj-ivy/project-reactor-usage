package com.ivy.rp.demo.doonxxx;

import org.slf4j.MDC;
import reactor.core.publisher.Flux;

/**
 * @author fangjie33
 * @date 2025/8/23 22:42
 * @description
 */
public class TraceIdDemo {
    public static void main(String[] args) {
        Flux.range(1, 5)
                .transform(TraceIdContextOperator::withTraceId)
                .map(i -> {
                    // 现在在boundedElastic线程中可以正确获取traceId
                    String traceId = MDC.get("traceId");
                    return "处理元素: " + i + ", traceId: " + traceId;
                })
                .subscribe(System.out::println);
    }
}
