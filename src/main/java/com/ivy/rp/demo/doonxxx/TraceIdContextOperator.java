package com.ivy.rp.demo.doonxxx;

import org.slf4j.MDC;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * @author fangjie33
 * @date 2025/8/23 22:20
 * @description
 */
public class TraceIdContextOperator {

    /**
     * 为Flux添加traceId支持，并切换到boundedElastic线程池
     */
    public static <T> Flux<T> withTraceId(Flux<T> flux) {
        return withTraceId(flux, () -> UUID.randomUUID().toString());
    }

    /**
     * 为Flux添加指定traceId支持，并切换到boundedElastic线程池
     */
    public static <T> Flux<T> withTraceId(Flux<T> flux, Supplier<String> traceIdSupplier) {
        // 1. 在当前线程捕获MDC上下文并生成traceId
        Map<String, String> originalContext = MDC.getCopyOfContextMap();
        String traceId = traceIdSupplier.get();

        return flux
                // 2. 在发布者线程设置初始上下文
                .contextWrite(context -> context.put("traceId", traceId))
                // 3. 切换线程池
                .publishOn(Schedulers.boundedElastic())
                // 4. 在新线程中恢复上下文
                .doOnNext(item -> setupMdcContext(originalContext, traceId))
                .doOnError(error -> setupMdcContext(originalContext, traceId))
                // 5. 确保最终清理
                .doFinally(signalType -> MDC.clear());
    }

    /**
     * 为Mono添加traceId支持，并切换到boundedElastic线程池
     */
    public static <T> Mono<T> withTraceId(Mono<T> mono) {
        return withTraceId(mono, () -> UUID.randomUUID().toString());
    }

    /**
     * 为Mono添加指定traceId支持，并切换到boundedElastic线程池
     */
    public static <T> Mono<T> withTraceId(Mono<T> mono, Supplier<String> traceIdSupplier) {
        // 1. 在当前线程捕获MDC上下文并生成traceId
        Map<String, String> originalContext = MDC.getCopyOfContextMap();
        String traceId = traceIdSupplier.get();

        return mono
                // 2. 在发布者线程设置初始上下文
                .contextWrite(context -> context.put("traceId", traceId))
                // 3. 切换线程池
                .publishOn(Schedulers.boundedElastic())
                // 4. 在新线程中恢复上下文
                .doOnNext(item -> setupMdcContext(originalContext, traceId))
                .doOnError(error -> setupMdcContext(originalContext, traceId))
                // 5. 确保最终清理
                .doFinally(signalType -> MDC.clear());
    }

    /**
     * 恢复MDC上下文并设置traceId
     */
    private static void setupMdcContext(Map<String, String> originalContext, String traceId) {
        // 清除可能存在的残留上下文
        MDC.clear();
        // 恢复原始上下文
        if (originalContext != null) {
            MDC.setContextMap(originalContext);
        }
        // 设置当前traceId
        MDC.put("traceId", traceId);
    }
}
