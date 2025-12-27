# Mono API

## create

在响应式编程中 Mono#create 方法是一个非常灵活的创建 Mono 的方法，
它允许你通过 MonoSink 手动控制数据流的发射，包括成功发射数据、发射错误或完成信号。

> 注意：create 是一个低级的API，一般情况不建议使用，除非没有封装的高级方法或者
> 目前的方法无法满足现有的业务需求。

     1、将传统的回调式 API 转换为响应式流
     2、手动控制数据流的发射，实现自定义的背压策略。
     3、处理异步操作的结果并转换为响应式类型
     4、需要精细控制背压或处理复杂的异步逻辑时

> 方法
>
> 1、success()/success(T)/error(Throwable)
>
> 2、onRequest()/onCancel/onDispose
>
> 3、contextView

[MonoCreateExamples.java](MonoCreateExamples.java)

## defer

用于 “延迟创建 Mono 实例”，直到有订阅者才会执行创建逻辑。
> 使用场景：
>
> 1、每次订阅都需要重新计算结果的场景（如获取实时数据）
>
> 2、避免提前订阅时就执行创建逻辑的情况
>
> 3、依赖外部状态的场景，确保每次订阅都能获取最新状态

[MonoDeferExamples.java](MonoDeferExamples.java)

### deferContextual
用于 “延迟创建 Mono 实例”，直到有订阅者才会执行创建逻辑。与 defer 的主要区别在于 能够访问当前的 Context 上下文信息。

Context 是 Reactor 中用于响应式流中传递元数据（如请求ID、认证信息）的机制。

DeferContextual 适用场景；
- 需要在订阅阶段访问 Context 中的数据。
- 希望根据 Context 中的信息动态创建Mono。
- 需要将上下文信息传递给下游操作或外部系统。

如：分布式追踪、认证授权、请求上下文传递、基于上下文动态配置。

### transformDeferredContextual 
作用：处理响应式流与上下文（Context）交互的操作符。在流的订阅阶段动态访问上下文信息并转换流。

特点：
- 延迟访问上下文：等流订阅时才会去访问当前 Context
- 流转换能力：基于上下文对流进行转换处理
- 上下文感知：能够感知并使用流所在的上下文环境中的数据

与 deferContextual 区别
- deferContextual 创建一个新的 Mono，依赖于上下文
- transformDeferredContextual 用于转换已有的流，同时访问上下文。

## from***

from类的方法主要是将源头操作类型（同步 / 异步、有返回值 / 无返回值、是否抛异常）优雅的将传统的代码整合到响应式流中。

### fromCallable

    包装有返回值且可能抛出异常的同步操作，将其转换为响应式流。适合处理需要返回结果的阻塞方法。（本地计算、文件读取、HTTP操作）。

```java
 public static void fromCallableExample() {
    Callable<String> dbQuery = () -> {
        // 模拟数据库查询（同步阻塞操作）
        Thread.sleep(1000);
        return "姓名：张三，年龄：25";
    };

    Mono<String> result = Mono.fromCallable(dbQuery)
            .doOnError(e -> System.err.println("查询失败: " + e.getMessage()));

    result.subscribe(data -> System.out.println("收到数据: " + data));
}
```

### fromCompletionStage

    将 Java 8 的 CompletionStage 转换为 Mono，用于整合异步非阻塞 API（如异步 HTTP 客户端、NIO操作等）

### fromFuture

    将 Java 8 的 CompletableFuture 转换为 Mono。其与CompletionStage 本质上的区别在于通用性上，
    CompletableFuture 是 CompletionStage 子类。建议优先使用 fromFuture，语义更明确，如果需要使用
    CompletionStage 其它子类，则需要使用 fromCompletionStage。

### fromRunnable

### fromSupplier

### fromDirect

| 方法                  | 	输入类型	               | 核心场景                                  | 	特点                  |
|---------------------|----------------------|---------------------------------------|----------------------|
| fromCallable        | 	Callable<T>         | 	有返回值、可能抛异常的同步操作                      | 	支持受检异常，延迟执行         
| fromCompletionStage | CompletionStage<T>   | 整合 Java 8 异步 API（如 CompletableFuture） | 非阻塞，支持异步回调           
| fromFuture          | CompletableFuture<T> | 整合 Java8 异步API                        | 非阻塞，支持异步回调           
| fromRunnable        | Runnable             | 无返回值的副作用操作（如清理）                       | 完成后发射 onComplete，无数据 
| fromSupplier        | Supplier<T>          | 无参数、无受检异常的简单值计算                       | 语法更简洁，不支持受检异常        
| fromDirect          | Publisher<T>         | 包装已有 Publisher 并确保单值语义                | 多元素会触发错误，强化 Mono 约束  

## delay**

### delay

    创建一个在指定时间后才会发出完成信号的 Mono。主要用于实现延迟执行的功能。在响应式编程中处理定时任务的常用方式。

    1、模拟延迟响应
    2、限流或者控制请求频率
    3、重试前的延迟
    4、定时任务

    - Mono.delay(Duration)
    - delay(Duration duration, Scheduler timer)

### delayElement

    - delayElement(Duration delay, Scheduler timer)
      * 根据任务的类型可以指定调度器
      * 适合对线程模型更精确控制的场景！！
    - delayElement(Duration delay)
      * 默认使用 Schedulers.parallel() 调度器
      * 适合于计算密集型的延迟操作
    - delayUntil()
      在 Project Reactor 中，delayUntil 是一个强大的延迟操作符。它允许根据序列中的每个元素的值动态决定延迟时间。
        或者等待另一个异步操作完成后在发射当前元素。
    - delaySubscription()

## empty

## error

## firstWithSignal

## ignoreElements

## just/justOrEmpty

## never

## sequenceEqual ！！！！

## using/usingWhen/when ！！！！

## flatMap/flatMapMany
- map
  简单的同步转换，比如：基础类型转换、对象属性映射、简单逻辑处理（字符串拼接、大小写转换）等。
 > 同步、一对一地转换，不改变流的结果和异步特性
- flatMapMany
 该方法是 Mono 和 Flux 都提供的一个操作符，其核心作用是将上游发射的单个元素转换为一个 Flux 流，并将
 这个 Flux 中的所有元素 “平铺” 到下游的流中。
 > 简单说：“当个元素” -> "多个元素的序列"

 > 使用场景：
 > - 比如查询用户的订单（一个用户可能有多个订单）
 > - Mono<List<String>> -> Flux<String> 相当于 fromIterable()

- flatMap
  将流中的每个元素转换为另一个流。乱序处理上游元素
- concatMap
  将流中的每个元素转换为另一个流。严格按照上游元素的顺序处理子流

总结：flatMap 和 concatMap 核心作用都是将上游接收元素，通过一个函数转换为另外一个元素。
![img.png](img/img.png)
使用建议：
- 优先使用 flatMap，但是如果需要严格保证顺序或者流之间有依赖关系的，则使用 concatMap

## zip
zip 操作符用于组合多个响应式流（Mono/Flux），核心作用，等待所有流都发出元素后，将这些元素按顺序组合成一个新的对象。

注意：最多 8 个,当组合2个流时，可以直接在参数中传递 BiFunction，当组合 3 个及以上时，没有接收BiFunction
函数的，必须使用map使用 Tuple 取出在组合。或者使用 zipWith

主要使用场景；
- 并行执行多个独立操作并汇总结果
- 组合多个数据源的数据
- 等待多个条件满足后执行下一步

[MonoZipExamples.java](MonoZipExamples.java) 类似于 Java 并发包中的 CountDownLatch

### zipWith
在 Project Reactor 中，zipWith 用于组合两个响应式流（Mono或Flux）的操作符，它能将两个流中位置
对应的元素配置组合，生成一个新流。

与 zip 相比 zipWith 更适合在链式调用中组合当前流和另外一个流。

使用场景：
- 两两组合两个相关流
- 链式组合多个流
- 合并并行操作结果

注意：在合并 Flux 流时，长度会对齐，忽略多余元素。

### zipWhen
在 Project Reactor 中，zipWhen 是一个用于动态组合响应式流的操作符，它的核心特点是：根据第一流的结果动态的创建第二个流，
然后将两个流的结果组合起来。

与 zip 的区别在于 zipWhen 允许根据第一个流的元素动态创建第二个流，从而实现更灵活的组合方式。

主要使用场景；
- 依赖前置结果
- 动态条件下的流组合
- 顺序依赖异步操作

### zipDelayError
在 Project Reactor 中，zipDelayError 是zip操作符的变体，它的核心特性是**延迟传播错误**。

即当其中一个流发生错误时，也会等待所有的流完成后，再将所有的错误汇总并传播。

使用场景；
- 需要收集所有错误的场景
- 批量操作需要完整结果
- 容忍部分失败的并行任务

## as

## and

## block

## cast

## cache ！！！！

Mono cache 用于缓存Mono的结果，以避免重复执行底层操作。避免在多次订阅同一个Mono且希望重用第一次计算结果。

### 使用场景

- expensive操作优化：当 Mono 代表一个耗时或资源密集型操作（数据库操作、API调用）时，缓存结果可以避免重复执行。
- 保持结果一致性：确保多次订阅获得相同的结果，即使原始数据源发生变化。
- 提高性能：减少不必要的计算和外部交互，提升系统响应速度。

### cache()

### cache(Duration ttl)

### cache(Duration ttl, Scheduler timer)

- timer：指定一个线程，异步计算过期时间

### cache(Function<? super T, Duration> ttlForValue,

Function<Throwable, Duration> ttlForError, Supplier<Duration> ttlForEmpty)
复杂场景下使用！！！

- ttlForValue：正常值的缓存时间
- ttlForError：错误缓存的时间
- ttlForEmpty：空值的缓存时间

## cacheInvalidateIf ！！！！

在 Project Reactor 中 cacheInvalidateIf 操作符用于根据条件淘汰缓存。根据原始输入数据而不是结果来决定清除缓存，
提供更精细化的缓存控制能力。

### 功能说明

cacheInvalidateIf 接收一个 Predicate<T> 函数，当返回true时，会清除缓存，否则会使用缓存

### 关键说明

- 基于原始输入判断：
- 主动清除：根据输入条件清除缓存
- 与其它缓存操作符号配合：通常与cache结合使用，先设置缓存，在添加清除条件

## cacheInvalidateWhen ！！！！

## cancelOn

## checkPoint

## concatWith

## contextCapture/contextWrite/

## contextWriteSkippingContextPropagation

## defaultIfEmpty

## delay**

## doOn**

## elapsed

## expandDeep/expand

## filter/filterWhen

## flatMap/flatMapMany/flatMapIterable

## onError**

## retry**

## repeat**

## take**

## tap

## then**

在 Reactor 中，then() 是一个用于**等待上游操作完成后执行后续逻辑**的操作符。
核心作用：忽略上游元素，只关注上游完成信号。

- 特性；
    - 忽略上游元素：会忽略上游流发射的所有元素，只关心上游是否正常完成（onComplete）或者异常（onError）。
    - 返回 Mono<Void>：上游完成后，then 会发射一个 onComplete信号，并返回 Mono<Void>
    - 传递错误信号：如果上游出错（onError），then 会直接传递错误，不执行逻辑
- 执行时机；
    - **只有上游流完全结束后才会执行**
        - 上游发射所有元素并触发 onComplete -> then 执行后续逻辑
        - 上游触发 onError -> then 直接传递错误，后续逻辑不执行
        - 上游流被取消 cancel -> then 后续逻辑不执行
    - 使用场景；
        - 串联多个无依赖的操作(同步/异步)
        - 忽略上游数据，只关注完成状态

      thenEmpty()/thenMany()

##    

# Flux API

## interval
Interval 方法是**周期性发射递增长整数**的工厂方法。
常用于创建定时任务、周期性数据生成等场景。它的核心特点是按固定时间间隔发射元素（从 0 开始的递增 long 类型整数）。
  
    核心特性；
    - 周期性发射
    - 无限流
- Flux.interval(Duration period)	                按 period 间隔发射元素，初始延迟为 0
- Flux.interval(Duration delay, Duration period)	先延迟 delay 时间，再按 period 间隔发射元素
- Flux.interval(Duration delay, Duration period, Scheduler scheduler)	指定延迟、间隔和执行线程池


## replay
用于创建一个可重放的流，它能缓存已发射的数据，让后续订阅者也能获取到订阅已发射的数据。
- 核心特性
  - 缓存已发射的数据（缓存大小可配置）
  - 新订阅者会先收到缓存的历史数据，在接受新数据
  - 可通过参数控制缓存的大小或时间窗口
- 使用场景
  - 多个订阅者共享历史数据
  - 延迟订阅者补全数据
  - 避免重复计算

