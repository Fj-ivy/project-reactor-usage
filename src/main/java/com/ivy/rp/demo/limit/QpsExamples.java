package com.ivy.rp.demo.limit;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.reactor.ratelimiter.operator.RateLimiterOperator;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public class QpsExamples {
    public static void main(String[] args) throws InterruptedException {
//        delayElementsExample();

        resilience4jExample();
        TimeUnit.MINUTES.sleep(1);
    }

    public static void delayElementsExample() {
        Flux.range(1, 1000)
                .map(i -> "请求" + i)
                .delayElements(Duration.ofSeconds(1))
                .flatMap(QpsExamples::callExternalSystem)
                .subscribe(System.out::println);


    }

    public static void resilience4jExample() {
        // 200 QPS
        RateLimiterConfig config = RateLimiterConfig.custom()
                // 令牌刷新周期
                .limitRefreshPeriod(Duration.ofSeconds(1))
                // 每个周期允许的请求数
                .limitForPeriod(200)
                // 获取令牌的超时时间
                .timeoutDuration(Duration.ofMillis(100))
                .build();

        RateLimiter rateLimiter = RateLimiter.of("example", config);
        // 3. 待发送的请求流
        Flux<String> requestFlux = Flux.range(1, 1000)
                .map(i -> "请求" + i);

        // 4. 应用限流
        requestFlux
                .transformDeferred(RateLimiterOperator.of(rateLimiter)) // 对流量限流
                .flatMap(QpsExamples::callExternalSystem) // 调用外部系统
                .subscribe(System.out::println);

    }

    // 模拟调用外部系统
    private static Flux<String> callExternalSystem(String request) {
        return Flux.just("外部系统响应：" + request);
    }

}
