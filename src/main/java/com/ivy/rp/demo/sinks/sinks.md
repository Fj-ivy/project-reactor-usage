# Sinks
Sinks 是 Project Reactor 提供的一个强大的工具， Sink 是一种特殊的组件，用于手动控制的数据流发射器。
允许你在反应式流（Reactive Stream）之外手动发送数据、错误或完成信号。 它是连接非反应式代码和反应式代码的重要桥梁。

## 使用场景
- 非响应式转换为响应式流。如：回调、监听器或其它非响应式API中的数据发送到响应式管道。
- 事件源适配。将传统的事件驱动代码（GUI事件、消息队列监听）转换为响应式流。
- 手动控制数据流。在测试或者特殊的业务场景，需要精确控制数据发送的时机和内容。
- 桥接不同的异步模型。在不同的异步编程模型之间进行转换。

## Sinks类型
- Sinks.One: 发送单个元素，然后完成或出错。
- Sinks.Many: 发送多个元素，支持背压控制。
  - unicast():  单订阅者模式
  - multicast(): 多订阅者模式
  - replay()：可以重放历史数据给新的订阅者
- Sinks.Empty：仅用于发送“完成”或者“错误”信号，不发射任何数据元素，即空流, Mono<Void>
  > 场景：用于封装 “无返回值的异步操作”， 如：文件关闭、连接中断等事件
- Sinks.ManyWithUpstream: 一种包装型的Sink，可以将已有的响应式流作为上游，同时允许发送额外元素，实现 “上游流” + “手动流”的合并。
  > 场景：需要在现有流的基础上，手动插入额外的元素（如：合并外部信号）

注意：线程安全问题
- 默认情况，Sink 不是线程安全的。若需要多线程并发发射，需要使用支持序列化的策略。

# Sinks 关键方法
## Many
> 这些方法用于手动控制多元素流的发射逻辑、状态查询和转换。
- tryEmitNext(T element): 尝试向流中发射一个元素（非阻塞）。需要优雅处理发射失败情况。
- tryEmitComplete()：尝试发射“完成”信号，标记流正常结束（非阻塞）。用于手动结束流，通知订阅者所有元素发射完毕。
- tryEmitError(Throwable error)：尝试发射一个“错误”信号，标记流异常终止（非阻塞）。遇到异常时，主动终止并通知订阅者错误原因
- emitNext(T element, EmitFailureHandler handler)：发射一个元素（可能阻塞），失败时由 handler 决定是否重试。
- emitComplete(EmitFailureHandler handler)： 发射“完成”信号（可能阻塞），失败时由 handler 决定是否重试
- emitError(Throwable error, EmitFailureHandler handler)： 发送 “错误”信号
- currentSubscriberCount()：返回当前订阅者的数量。

![img.png](img.png)

## One
- asMono()：将 Sinks.One 转换为 Mono 类型，以便在响应式流中消费这个结果。
  > 作用：将 Sinks.One 转换为 Mono 类型，这个 Mono 会订阅原始 Sinks.One 的事件，当 Sinks.One 发射值或者错误时，
  > Mono 会将这些事件传递给订阅者。

  > 特性：1、冷序列，只有订阅者时才关联到 Sink.One 事件
  > 
  > 2、若 Sink.One 已完成（发射了值或者错误），后续订阅的 Mono 会立即收到已缓存的结果。
  > 
  > 3、若 Sink.One 未完成，Mono 的订阅者会等待，直到 Sink.One 触发事件或者被取消。

- emitValue()
  > 仅适合单线程、确定发射必然成功的场景，或希望通过异常强制暴露错误的调试场景，需谨慎使用，避免未捕获异常导致崩溃。
- tryEmitValue()
  > 更安全、灵活，适合大多数场景，尤其是多线程或需要处理发射失败的情况，通过返回值可明确判断状态并做针对性处理。

 区别：
  >![img_1.png](img_1.png)
  > emitValue() 和 tryEmitValue() 都是线程安全的，内部使用cas或锁保障，但多线程并发时，tryEmitValue需要手动处理异常。
  > **实际开发中，优先选择 tryEmitValue()，除非有明确理由必须使用 emitValue()**。


## EmitFailureHandler
- FAIL_FAST: 不会执行重试，立即失败（快速失败处理器）

## EmitResult
- OK: 成功发射信号（值、错误或完成信号）
- FAIL_TERMINATED：发射失败：因为 Sink 已提前终止（可能是正常完成或因错误终止）
- FAIL_OVERFLOW：发射失败：因为 Sink 的缓冲容量不足（仅适用于有缓冲策略的 Sink）
- FAIL_CANCELLED：发射失败：因为 Sink 被消费者中断（下游已取消订阅）
- FAIL_NON_SERIALIZED：发射失败：因为发射操作未序列化（多线程并发访问非线程安全的 Sink 时）
- FAIL_ZERO_SUBSCRIBER：发射失败：因为 Sink 从未被订阅，且没有缓冲信号的能力（如无缓冲的多播 Sink）


# 其它
> 通过 Sinks 实现需要注意到背压处理、缓存以及错误处理！！！！
