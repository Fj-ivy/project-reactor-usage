package com.ivy.rp.demo.cancel;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class CancelTraceUtil {
    private static final String DEFAULT_MESSAGE = "流被取消，追踪信息";

    // 为Flux添加取消追踪
    public static <T> Flux<T> withCancelTrace(Flux<T> flux,  String message) {
        return flux.doOnCancel(() -> {
            // 结合业务上下文信息，让日志更有价值
//            log.warn("{}: {}", message, DEFAULT_MESSAGE, new Exception("Cancel Trace"));
        });
    }

    // 为Mono添加取消追踪
    public static <T> Mono<T> withCancelTrace(Mono<T> mono, String message) {
        return mono.doOnCancel(() -> {
//            log.warn("{}: {}", message, DEFAULT_MESSAGE, new Exception("Cancel Trace"));
        });
    }

    // 简化调用（使用默认消息）
    public static <T> Flux<T> withCancelTrace(Flux<T> flux) {
        return withCancelTrace(flux, "");
    }
}
