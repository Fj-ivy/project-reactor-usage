# 流取消

在 Project Reactor 响应式编程中，流取消是一个非常重要的概念，它允许消费者在不再需要数据时
通知发布者停止发送数据，从而避免资源浪费。

- 取消是一种 “反向信号”：从订阅者（Subscriber）发送到发布者（Publisher），表示订阅者不在需要数据
- 取消后，发布者停止发送数据，并清理相关资源（数据库连接、网络请求）等。

## 触发取消的场景
### 主动取消（最常见）
调用Disposable.dispose()：订阅者主动取消订阅
```text
Disposable disposable = flux.subscribe();
// 主动取消
disposable.dispose(); // 这里会触发cancelled=true
```
### 操作符取消
操作符自动取消：如take(n)、takeUntil()等操作符在满足条件时自动取消。
- take(n)：获取前 n 个元素后自动取消
- take(Duration)：在指定时间内获取元素，超时后取消
- takeUntil(Predicate<? super T> predicate): 直到满足某个条件时取消
- first()/last()：获取第一个 / 最后一个元素后取消
- timeout(Duration)：超时未收到元素则取消并触发错误

```text
// 取3个元素后自动取消
flux.take(3).subscribe();
```
### 上游或下游触发的取消
- 下游处理完成：当订阅者的onComplete()被调用后，流会自动取消上游
- 错误传播：当onError()被调用时，流会取消上游以避免更多数据
- 背压机制：**下游无法处理数据时，可能会触发上游取消？？？** 

### 资源释放导致的取消
- 连接超时、网络中断等情况下，Reactor Netty 会自动取消相关流
- 容器或框架（如 Spring WebFlux）在请求结束时会取消相关流


## 如何定位取消源
可以通过添加跟踪日志来定位取消发生的位置，示例如下；
```text
flux.doOnCancel(() -> {
    System.out.println("流被取消！");
    // 打印调用栈以定位取消源头
    new Exception("取消跟踪").printStackTrace();
})
.subscribe();
```
Reactor Netty 常出现的原因；
- Http请求被客户端中断，但服务器仍在处理，如何解决？？？？
- 连接超时或者被关闭后仍有数据处理操作。
- 重复使用已经取消的连接或者流。


# 其它相关内容
## takeUntil
 takeUntil 操作符控制流的生命周期
```text
flux.takeUntil(condition) // 满足条件时自动取消
    .doOnCancel(() -> {
        // 确保在此处停止所有可能的数据源
        stopDataSource();
    })
    .subscribe();
```

## 资源清理
- doFinally
- using/usingWhen


｜操作符 ｜作用｜
- doOnCancel(Runnable) -> 仅在取消时执行清理逻辑
- doFinally(SignalType type-> {}) -> 在流终止（完成/出错/取消）时执行
- using()/usingWhen -> 声明式资源管理（类似 try-with-resource）
- onCancelResume -> 取消时切换到备用流

热流和冷流的取消
- 热流取消（share/ConnectableFlux） -> 仅取消当前订阅者，不影响其他订阅者
- 冷流取消（just/create）-> 取消源头，全部终止
