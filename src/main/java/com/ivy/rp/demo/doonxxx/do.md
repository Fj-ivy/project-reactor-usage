# Flux
![img.png](flux.png)
- doAfterTerminate(Runnable): Flux<T>
  - 使用场景：用于注册一个任务，在 Flux 正常终止（完成、错误等）后执行一些清理、记录日志等收尾工作。
  - 执行时机：Flux 经历任何形式的终止（onComplete()/onError()）之后，执行传入的 Runnable 任务。

- doOnCancel(Runnable): Flux<T>
  - 使用场景：当 Flux 的订阅被取消时触发，可用于处理取消相关的逻辑比如统计取消次数、做一些取消时的资源释放或状态标记。
  - 执行时机：[cancel.md](../cancel/cancel.md)

- doOnComplete(Runnable): Flux<T>
  - 使用场景：在 Flux 正常终止（完成）时执行一些操作，如记录日志、发送通知等。
  - 执行时机：Flux 正常终止（onComplete()）时执行传入的 Runnable 任务。
- doOnDiscard(Class<R>, Consumer<? super R>): Flux<T>
  - 使用场景：当 Flux 中某些元素被丢弃时（比如：背压策略、操作过滤等导致元素不被下游消费）。
   可以针对特定类型的被丢弃元素进行处理，像记录被丢弃元素信息用于排查问题、对被丢弃元素做一些资源回收（如果元素持有资源）。
  - 执行时机：当元素确定会被 Flux 丢弃时，针对匹配指定 Class 类型的元素，执行对应的 Consumer 。
- doOnEach(Consumer<? super Signal<T>): Flux<T>
  - 使用场景：可以对 Flux 发出的每个信号（onNext、onError、onComplete、onSubscribe）进行统一拦截和处理。比如全局的日志记录、监控每个信号的产生情况 。
  - 执行时机：每当 Flux 发出信号时
- doOnError(Consumer<? super Throwable>)
  - 使用场景：在 Flux 发生错误时执行一些操作，执行特定的错误处理逻辑，记录错误详情、转换错误信息格式用于外部系统展示等。
  - 执行时机：当 Flux 发出 onError 信号时，执行传入的 Consumer ，参数是对应的 Throwable 异常对象。
- doOnError(Predicate<? super Throwable>, Consumer<? super Throwable>)
- doOnError(Class<E>, Consumer<? super E>)
- doOnNext(Runnable): Flux<T>
  - 使用场景：Flux 每发出一个 onNext 就会执行， 可用于对每个元素进行额外处理，比如记录元素内容、对元素做一些转换前的验证或补充信息 。
  - 执行时机：每当 Flux 调用 onNext 方法发出一个元素时，就执行传入的 Consumer
- doOnRequest(LongConsumer)
  - 使用场景：用于响应下游订阅者的请求，可以在收到请求时做一些统计、调整生产速率等操作。 比如可以统计下游一共请求了多少数据量。
  - 执行时机：当下游订阅者调用 Subscription.request(long n) 方法来请求数据时，执行传入的 LongConsumer ，参数是请求的数据量 n 。
- doOnSubscribe(Consumer<? super Subscription>)
  - 使用场景：在 Flux 被订阅（即有订阅者调用 subscribe 方法 ）时执行逻辑，可用于记录订阅信息、初始化一些与订阅相关的资源或状态 。
  - 执行时机：当订阅者调用 subscribe 方法，Flux 内部建立 Subscription 并触发相关流程时，执行传入的 Consumer ，参数是创建的 Subscription 对象。
- doOnTerminate(Runnable)
  - 使用场景：在 Flux 终止（不管是正常完成 onComplete 还是因错误 onError 终止 ）之前执行逻辑，可用于在终止前做一些最后的资源检查、数据整理等操作 。
  - 执行时机：在 Flux 要发出终止信号（onComplete 或 onError ）之前，执行传入的 Runnable 。 与 doAfterTerminate 区分一下，一个终止前一个终止后。
- doFirst(Runnable)
  
  **_注意：doFirst线程特性：在订阅者所在的线程中执行_**
  - 使用场景：在 Flux 开始执行（发出第一个元素之前，**准确说是在订阅之后、第一个信号产生之前** ）时执行逻辑。
    - 初始化资源，比如设置一些全局的上下文变量、准备初始数据等
    - 记录订阅时机：日志打印 “流开始处理”的时间
    - 参数校验
    - 动态修改流
  - 执行时机：在 Flux 订阅之后，且在它发出第一个信号
- doFinally(Consumer<SignalType>)
  - 使用场景：在 Flux 最终终止时（包括正常完成、错误、取消三种终止情况 ）执行逻辑，通过 SignalType 可以区分不同的终止类型，从而做更细致的收尾处理 。
  - 执行时机：当 Flux 以任何形式终止（完成、错误、取消 ）时，执行传入的 Consumer ，参数 SignalType 枚举值标识具体的终止类型（COMPLETE 、ERROR 、CANCEL ）

# Mono
![img_1.png](mono.png)