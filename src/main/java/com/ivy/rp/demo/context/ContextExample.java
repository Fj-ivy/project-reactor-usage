package com.ivy.rp.demo.context;

import reactor.core.publisher.Mono;
import reactor.util.context.Context;

/**
 * @author fangjie33
 * @date 2025/8/24 11:00
 * @description
 */
public class ContextExample {
    public static void main(String[] args) {
        // 创建一个包含用户信息和追踪ID的Mono
        Mono<String> dataMono = Mono.just("敏感操作数据")
                // 添加权限检查操作
                .flatMap(data -> checkPermission().then(Mono.just(data)))
                // 处理数据
                .map(ContextExample::processData)
                // 记录操作日志
                .flatMap(result -> logOperation()
                        .then(Mono.just(result)));

        // 订阅时传入上下文信息
        dataMono.contextWrite(Context.of(
                "userId", "12345",
                "traceId", "trace-789-xyz",
                "userRole", "ADMIN"
        )).subscribe(
                result -> System.out.println("处理结果: " + result),
                error -> System.err.println("发生错误: " + error.getMessage())
        );
    }

    // 检查权限的方法，从Context中获取用户角色
    private static Mono<Void> checkPermission() {
        return Mono.deferContextual(contextView -> {
            String userRole = contextView.get("userRole");
            if ("ADMIN".equals(userRole)) {
                return Mono.empty(); // 权限通过
            } else {
                return Mono.error(new SecurityException("权限不足，需要ADMIN角色"));
            }
        });
    }

    // 处理数据的方法，从Context中获取用户ID
    private static String processData(String data) {
        // 在实际应用中，这里会有更复杂的处理逻辑
        return "处理后的[" + data + "]";
    }

    // 记录操作日志的方法，从Context中获取追踪ID和用户ID
    private static Mono<Void> logOperation() {
        return Mono.deferContextual(contextView -> {
            String userId = contextView.get("userId");
            String traceId = contextView.get("traceId");

            System.out.printf("日志 - 追踪ID: %s, 用户: %s 执行了操作%n", traceId, userId);
            return Mono.empty();
        });
    }
}
