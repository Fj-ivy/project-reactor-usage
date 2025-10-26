# Project Reactor
Project Reactor 是一个基于 JVM 的响应式编程库，遵循 Reactive Streams 规范，旨在处理异步、非阻塞的数据流，
特别适合构建 高性能、高可伸缩的应用程序（如微服务、实时数据处理）。其核心概念围绕 “响应式” 的设计思想展开。

# 核心组建
## Publisher
Publisher 为发布者，数据流的源头，负责生成并向订阅者发送数据。Reactor 中最常用的发布者为：
- Mono：表示包含0或1个元素的数据流（如：单结果查询，异步操作的完成信号）
- FLux：表示包含0到N个元素的数据流（如：集合、事件流）

## Subscriber
Subscriber 为订阅者，是数据流的消费者，定义了如何处理发布者发送的数据。它通过 subscribe() 方法订阅发布者。
并实现以下方法：
- onSubscribe(Subscription s): 订阅成功时调用，接收一个 Subscription 对象（用于控制数据流的需求）
- onNext(T t): 接受发布者发送的下一个元素 （可多次调用）
- onError(Throwable e): 当数据流出现错误时调用（终止数据）。
- onComplete(): 当数据流正常结束时调用 （终止数据流）

## Subscription
Subscription 是发布者与订阅者之间的桥梁，由发布者在 onSubscribe 中传递给订阅者。
- request(n):  订阅者向发布者请求 n 个元素（实现 “背压” 机制，避免发布者发送的数据过快导致订阅者过载）
- cancel(): 取消订阅

## Processor
Processor 处理器，其既是发布者也是订阅者，用于在数据流中间进行转换或处理（如：数据过滤 、映射、合并等）。
例如：Processor 可以接收一个Flux数据，处理后转发给另外一个 Subscriber。

# 核心概念
## Backpressure
Backpressure 是 Reactor 处理异步数据流的核心机制。订阅者可以根据自身处理能力，向发布者 “反向施压”，控制
数据发送的速度，避免内存溢出或性能问题。

> 工作原理：订阅者通过 request(n) 反向告知生产者，最多能处理 n 个元素，发布者仅发送不超过 n 个元素，直到订阅者再次请求。
> 背压确保数据流的 “推拉平衡”，是响应式编程区别传统回调机制的关键特性。

背压策略
- BUFFER：缓冲超出元素（默认策略，可能导致内存溢出）
- DROP：丢弃超出订阅者需求的元素
- LATEST：只保留最新的元素，丢弃旧的超出元素
- ERROR：当背压无法处理时抛出OverflowException
- IGNORE：忽略背压请求，可能导致数据丢失或溢出

## Operators
Operators 操作符是Reactor中处理数据流的核心工具，用于对数据流进行转换、过滤、组合等操作。操作符通过“链式调用”。
- 创建：just
- 转换：map、flatmap
- 过滤：filter
- 组合：merge、zip
- 错误处理：onErrorReturn、onErrorResume、doOnError
- 生命周期管理：doOnNext、doOnComplete

## Scheduler
Scheduler 调度器，用于控制数据流的执行线程，实现异步操作的线程管理。Reactor内置多种；
- Schedulers.boundedElastic() ： 弹性线程池，适应于阻塞操作，如IO调用
- Schedulers.parallel(): 并行线程池，适应于 CPU 密集型
- Schedulers.immediate(): 当前线程（默认 同步执行）
- Schedulers.single(): 单一线程（适应于轻量级任务）

Project Reactor还提供了大量的自定义线程池的方法，可以根据自身业务场景进行自定义配置。如果使用JDK21的话
直接可以使用虚拟线程。

通过 subscribeOn 和 publishOn 方法指定线程。
- subscribeOn 指定发布者产生数据的线程（整个流源头线程，甚至影响整个流的操作）
- publishOn 指定后续操作执行的线程，仅影响操作符之后的所有步骤。

# 错误处理机制
## 异常处理
Project Reactor 提供了强大的错误处理机制，用于在响应式流中优雅地处理异常。
- 基本错误传播
```text
Flux.just(1, 2, 3)
    .map(i -> {
        if (i == 2) {
            throw new RuntimeException("出错了");
        }
        return i * 2;
    })
    .subscribe(
        value -> System.out.println("接收到: " + value),
        error -> System.err.println("捕获到错误: " + error.getMessage()),  // 错误处理
        () -> System.out.println("完成")
    );
```
- onErrorReturn: 当发生错误时，返回一个默认值，并正常终止
```text
Flux.just(1, 2, 3)
    .map(i -> {
        if (i == 2) throw new RuntimeException("错误");
        return i;
    })
    .onErrorReturn(-1)  // 发生错误时返回-1
    .subscribe(System.out::println);  // 输出: 1, -1
```
- onErrorResume: 当发生错误时，切换到一个备选流
```text
Flux.just(1, 2, 3)
    .map(i -> {
        if (i == 2) throw new RuntimeException("错误");
        return i;
    })
    .onErrorResume(e -> {
        // 可以根据不同异常类型返回不同的备选流
        if (e instanceof RuntimeException) {
            return Flux.just(10, 20, 30);
        } else {
            return Flux.empty();
        }
    })
    .subscribe(System.out::println);  // 输出: 1, 10, 20, 30
```
- onErrorContinue: 当出现错误时，忽略错误元素继续处理后续元素
```text
Flux.just(1, 2, 3)
    .map(i -> {
        if (i == 2) throw new RuntimeException("错误");
        return i;
    })
    .onErrorContinue((e, value) -> {
        System.err.println("处理值 " + value + " 时出错: " + e.getMessage());
    })
    .subscribe(System.out::println);  // 输出: 1, 3
```
- doOnError: 当出现错误时，仅记录错误，但不处理（错误会继续传播）
```text
Flux.just(1, 2, 3)
    .map(i -> {
        if (i == 2) throw new RuntimeException("错误");
        return i;
    })
    .doOnError(e -> System.err.println("记录错误: " + e.getMessage()))
    .subscribe(
        System.out::println,
        e -> System.err.println("最终处理错误: " + e.getMessage())
    );
```
- 异常的包装
  - bubble：强调冒泡，描述的是异常从发生点向下游传播的自然行为，像水中的气泡向上浮动一样。
    当流中某个操作抛出异常时，会跳过后续的正常操作，一直向下传播，直到被某个错误处理器捕获。
  > 特点：1、会跳过后续所有的正常操作，2、可被多个错误处理器捕获，3、一但异常流立刻终止。
  - propagate：强调传播，异常按照 Reactive Streams 规范在流中传递的机制。确保异常能被正确传递到下游并终止流。
  > 使用场景：
  > 
  > 1、检查型异常转换，将 Checked Exception 转换为 unChecked Exception.
  > 
  > 2、异常上下文保留，在传递异常时保留原始异常信息
  > 
  > 3、确保异常正确传递，保证异常被下游错误处理器捕获
  
  - unwrap：获取被包装的异常的原始异常。【3.4+】propagate与unwrap有所变化
  > 作用：获取原始异常、简化异常处理并且保留异常上下文，方便问题的排查。

## 重试机制
- retry：发生错误重试。
- retryWhen：发生错误重试，但是能更精细化控制重试的规则。

# 冷流与热流
> 冷流与热流的区别在于：是否与订阅者绑定，以及数据是否被共享。
## 冷流
- 隔离：订阅者获取的数据互不影响，每个订阅者获取相同数据。
- 被动：没有订阅者流不会执行。

## 热流
- 共享：根据订阅者订阅的时机，每个订阅者获取到数据不同。
- 主动：不管有没有订阅者，流都会自动执行。
