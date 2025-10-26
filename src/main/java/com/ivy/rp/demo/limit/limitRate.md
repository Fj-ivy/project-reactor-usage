# limitRate
在 Project Reactor 中，limitRate() 是一个用于控制数据流速的操作符，主要作用是限制订阅者从
上游接收元素的速度，防止下游处理速度跟不上上游产生速度而导致的背压问题。
> “控制请求量” 和 “动态补充请求” ！！！！

## 作用说明
limitRate(n) 会告诉上游最多可以发送 N 个元素，当这些元素被下游处理后，会再向上游请求更多的元素。
关键参数：
- prefetch： 初始请求元素的数量，默认 32
- lowTide：当剩余元素低于这个阙值时，会自动向上游请求更多元素，默认 prefetch 的 75%。

## 使用场景
- 下游处理较慢时：下游需要调用 数据库、外部网络调用等耗时操作。限制上游发送速度，避免下游被 “压垮”。
- 控制内存占用：处理大量数据（如百万级元素）时，通过限制单次请求量，避免一次性加载过多数据到内存。
- 批处理场景：需要固定批次处理数据，通过 limitRate 精准控制批次大小。

# 对并发力的影响
- 控制并发压力：限制上游一次性发送的元素数量，避免下游并发线程被 “瞬时灌满”。
- 平衡并发效率：防止一次性发送过多元素，导致下游并发线程争抢资源（如：CPU、内存），反而降低处理效率。

# 对 CPU 使用率的影响
- 避免 CPU 峰值过高：防止任务堆积，CPU 可能因频繁上下文切换或处理过载而飙升。limitRate会让CPU更平稳！
- 防止 CPU 利用率不足：limitRate 设置过小，会导致上游发送元素过慢，下游处于 “等待状态”，CPU 利用率偏低！！


# 限流
## 原生
利用 delayElements 控制元素发送间隔，并配合 window 批量控制，适合简单场景。
```text
// 控制 QPS 为 200：即每 5 毫秒发送 1 个请求（1秒/200=5ms）
requestFlux
      // 每个请求间隔 5ms
      .delayElements(Duration.ofMillis(5)) 
      .flatMap(request -> {
         // 发送请求到外部系统（如 HTTP 调用）
         return callExternalSystem(request);
      })
      .subscribe();
```

## 使用令牌桶（推荐）
令牌桶算法更加精准，可控制 “令牌生成速率” 使用 Resilience4j 的 RateLimiter 组件，与Reactor无缝集成。
```text
<dependency>
   <groupId>io.github.resilience4j</groupId>
   <artifactId>resilience4j-reactor</artifactId>
</dependency>

<dependency>
   <groupId>io.github.resilience4j</groupId>
   <artifactId>resilience4j-ratelimiter</artifactId>
</dependency>
```
代码示例
```text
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
Flux<String> requestFlux = Flux.range(1, 1000).map(i -> "请求" + i);

// 4. 应用限流
requestFlux
      .transformDeferred(RateLimiterOperator.of(rateLimiter)) // 对流量限流
      .flatMap(QpsExamples::callExternalSystem) // 调用外部系统
      .subscribe(System.out::println);
```