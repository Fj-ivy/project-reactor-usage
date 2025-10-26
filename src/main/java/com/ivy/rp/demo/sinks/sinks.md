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

# Sinks 与 Flux

> 通过 Sinks 实现需要注意到背压处理、缓存以及错误处理！！！！
