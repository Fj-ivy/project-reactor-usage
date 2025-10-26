# Schedulers 调度器
Scheduler（调度器）是用于 **控制任务执行线程** 的核心组件，它决定了响应式流中的操作在哪个线程池上执行。
通过 Scheduler，可以 灵活的管理线程资源、实现异步、并发或并行处理。
- 线程管理：维护线程池，负责任务提交、执行和回收
- 线程切换：允许流在不同阶段切换执行线程
- 并发控制：通过不同类型的 Scheduler 控制任务的并发策略
- 非阻塞支持：适配不同类型任务（IO密集型、CPU密集型），优化资源利用率

## 内置线程池
- Schedulers.immediate()
  - 特点：在当前线程立即执行，不切换线程
  - 适用场景：不需要线程切换的同步操作，或作为默认调度器的 fallback

- Schedulers.single()
  - 特点：使用单个可复用的线程，所有任务串行执行
  - 适用场景：轻量级、快速的串行任务
  - 注意：全局共享一个线程，避免执行耗时操作（否则会阻塞所有使用该调度器的任务

- Schedulers.parallel()
  - 特点：使用固定大小的线程池（线程数 = CPU 核心数） 
  - 适用场景：CPU 密集型任务（如计算、数据处理）

- Schedulers.boundedElastic()
  - 特点：动态线程池（线程数 = CPU 核心数 * 4），支持阻塞操作
  - 适用场景：IO 密集型任务（如网络请求、文件读写、数据库查询）

- Schedulers.timer()
  - 特点：用于定时任务的线程池

- Schedulers.fromExecutorService(ExecutorService executor)
  - 桥接 Java 原生线程池与 Reactor 调度机制
  - 可以将 Java 中标准的 ExecutorService 包装为 Reactor 的 Scheduler。
  - 可以将自定义的 的线程池集成到 Reactor 中，可以复用已有的线程池
  - 使用场景
    - 自定义线程池：当需要精细化控制线程池每个核心参数时，可以使用该方式
    - 复用已有的线程池：当需要复用已有的线程池时，避免资源浪费
    - 替换 Reactor 内置线程池，如果参数不符合需求，也可以使用该方式
- Schedulers.from

除此之外，根据自身业务可以自定义线程池！！！

## 线程切换
- publishOn(): 影响后续操作的执行线程。
- subscribeOn(): 影响整个序列的订阅源头线程。

# 最佳实践
- 避免滥用线程切换
  - 不必要的线程切换会增加开销，仅在需要时使用（如从 I/O 线程切换到计算线程）
- 区分 CPU 密集型与 I/O 密集型任务
  - CPU 密集型：用 Schedulers.parallel()（利用多核，避免线程过多导致上下文切换）
  - I/O 密集型：用 Schedulers.boundedElastic()（支持阻塞，动态扩容线程）
- parallel()/single()
  - 线程数量固定，阻塞会导致任务排队，会影响性能。
- 资源管理器
  - 自定义调度器（如：Schedulers.fromExecutorService()）需手动关闭，避免资源泄漏

