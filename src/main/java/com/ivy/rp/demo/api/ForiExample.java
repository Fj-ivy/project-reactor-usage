package com.ivy.rp.demo.api;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

/**
 * @author fangjie33
 * @date 2025/12/21 23:27
 * @description
 */
public class ForiExample {
    public static void main(String[] args) throws InterruptedException {

        // 1. 创建 Sinks.Many：多播模式，无重播历史，默认背压（缓冲区容量128，溢出抛异常）
        Sinks.Many<String> sink = Sinks.many()
                .multicast()
                .onBackpressureBuffer();

        // 2. 获取订阅用的 Flux（所有订阅者共享此 Flux）
        Flux<String> flux = sink.asFlux();

        // 3. 订阅者1：异步消费
        flux.subscribeOn(Schedulers.parallel())
                .subscribe(data -> System.out.println("订阅者1 接收：" + data),
                        error -> System.err.println("订阅者1 异常：" + error),
                        () -> System.out.println("订阅者1 完成"));

        // 4. 订阅者2：同步消费
        flux.subscribe(data -> System.out.println("订阅者2 接收：" + data),
                error -> System.err.println("订阅者2 异常：" + error),
                () -> System.out.println("订阅者2 完成"));

        // 5. 生产数据（非阻塞发送）
        for (int i = 1; i <= 3; i++) {
            String data = "消息" + i;
            // tryEmitNext：非阻塞发送，返回结果枚举（SUCCESS/FAILED_OVERFLOW/FAILED_TERMINATED 等）
            Sinks.EmitResult result = sink.tryEmitNext(data);
            System.out.println("发送 " + data + " 结果：" + result);
            Thread.sleep(500); // 模拟生产延迟
        }

        // 6. 完成 Sink（所有订阅者会收到 onComplete）
        sink.tryEmitComplete();

        // 等待消费完成
        Thread.sleep(1000);
    }

}
