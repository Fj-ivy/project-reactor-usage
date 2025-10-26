package com.ivy.rp.demo.flux;

import reactor.core.Disposable;
import reactor.core.publisher.ConnectableFlux;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

// publish(): 将冷流转换为热流
// connect(): 触发数据流开始发布
// autoConnect(n): 当订阅者达到 n 时才自动触发connect() （无需手动触发）
// refCount(n): 类似 autoConnect(n), 但当订阅者数量少于n时会自动取消上游，重新达到 n 时重启
public class ConnectableFluxExample {
    public static void main(String[] args) throws InterruptedException {
//        connectableFluxExample();
//        autoConnectExample();
        refCountExample();
    }


    public static void connectableFluxExample() {
        // 1. 创建冷流
        Flux<Integer> coldFlux = Flux.range(1, 3)
                .doOnSubscribe(s -> System.out.println("上游被订阅（热流）"))
                .doOnNext(i -> System.out.println("生成数据:  " + i));

        // 2. 转换热流
        ConnectableFlux<Integer> hotFlux = coldFlux.publish();
        System.out.println("订阅者1开始订阅");
        hotFlux.subscribe(d -> System.out.println("订阅者1接收: " + d));

        // 4. 订阅者2订阅
        System.out.println("订阅者2开始订阅");
        hotFlux.subscribe(i -> System.out.println("订阅者2接收: " + i));

        // 5. 手动触发数据发布（此时上游才开始执行）
        System.out.println("调用connect()");
        hotFlux.connect();
    }

    public static void autoConnectExample() throws InterruptedException {
        Flux<Long> coldFlux = Flux.interval(Duration.ofSeconds(1))
                .doOnSubscribe(s -> System.out.println("上游被订阅（热流）"))
                .doOnNext(i -> System.out.println("生成数据:  " + i))
                .doOnCancel(() -> System.out.println("上游被取消"));

        ConnectableFlux<Long> hotFlux = coldFlux.publish();
        Flux<Long> autoConnectFlux = hotFlux.autoConnect(2);

        System.out.println("订阅者1开始订阅");
        autoConnectFlux.subscribe(d -> System.out.println("订阅者1接收: " + d));

        TimeUnit.SECONDS.sleep(1);
        // 4. 订阅者2订阅
        System.out.println("订阅者2开始订阅");
        Disposable disposable = autoConnectFlux.subscribe(i -> System.out.println("订阅者2接收: " + i));

        TimeUnit.SECONDS.sleep(3);

        System.out.println("订阅者2 取消订阅");
        disposable.dispose();

        // 在继续运行 5s 观察数据
        TimeUnit.SECONDS.sleep(5);
    }

    public static void refCountExample() throws InterruptedException {
        // 1. 创建冷流：每1秒发射一个递增数字
        Flux<Long> coldFlux = Flux.interval(Duration.ofSeconds(1))
                .doOnSubscribe(s -> System.out.println("[上游] 开始执行"))
                .doOnCancel(() -> System.out.println("[上游] 被取消（停止发射数据）"))
                .doOnTerminate(() -> System.out.println("[上游] 终止"));

        // 2. 转换为热流并应用refCount(2)
        ConnectableFlux<Long> connectable = coldFlux.publish();
        Flux<Long> refCountFlux = connectable.refCount(2); // 订阅者≥2时启动，<2时取消

        // 3. 第一个订阅者
        System.out.println("订阅者1开始订阅");
        Disposable sub1 = refCountFlux.subscribe(
                i -> System.out.println("订阅者1接收: " + i),
                err -> err.printStackTrace(),
                () -> System.out.println("订阅者1：流结束")
        );

        // 等待1秒（此时只有1个订阅者，流未启动）
        Thread.sleep(1000);

        // 4. 第二个订阅者（此时订阅者=2，流启动）
        System.out.println("\n订阅者2开始订阅");
        Disposable sub2 = refCountFlux.subscribe(
                i -> System.out.println("订阅者2接收: " + i),
                err -> err.printStackTrace(),
                () -> System.out.println("订阅者2：流结束")
        );

        // 运行3秒（流正常发射3个数据）
        Thread.sleep(3000);

        // 5. 订阅者2取消订阅（关键步骤：通过Disposable真正取消）
        System.out.println("\n订阅者2执行取消操作");
        sub2.dispose(); // 这一步会触发订阅者数量减少

        // 等待2秒（观察流是否继续）
        Thread.sleep(2000);

        // 6. 验证订阅者1是否还能收到数据
        System.out.println("\n2秒后，订阅者1是否还能收到数据？（不会）");


        Disposable sub3 = refCountFlux.subscribe(
                i -> System.out.println("订阅者3接收: " + i),
                err -> err.printStackTrace(),
                () -> System.out.println("订阅者3：流结束")
        );

        Thread.sleep(3000);
    }
}
