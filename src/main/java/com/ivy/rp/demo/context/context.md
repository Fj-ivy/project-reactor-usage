# Context
在 Project Reactor 中 context 是一种在响应式流（Flux/Mono）传递元数据机制，
它类似于线程本地变量 ThreadLocal，但它专为响应式编程设计，能够在异步操作链中安全地传递上下文信息。

## 主要使用场景
- 分布式追踪：传递 TraceId、SpanId 等追踪信息
- 认证授权：传递用户身份信息、权限令牌等，在流处理过程中进行权限验证
- 请求上下文：传递参数等
