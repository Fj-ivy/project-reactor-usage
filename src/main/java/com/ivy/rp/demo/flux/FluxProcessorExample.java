package com.ivy.rp.demo.flux;

import reactor.core.Disposable;
import reactor.core.publisher.ReplayProcessor;

public class FluxProcessorExample {
    public static void main(String[] args) {
        // 创建ReplayProcessor，指定缓存最近2个元素
        ReplayProcessor<Integer> processor = ReplayProcessor.create(2); // 核心：historySize=2

        // 发送元素
        processor.onNext(1);
        processor.onNext(2);
        processor.onNext(3); // 此时缓存中是 [2, 3]（只保留最近2个）

        // 第一个订阅者：会收到缓存的2个元素
        System.out.println("订阅者1接收：");
        Disposable disposable = processor.subscribe(
                num -> System.out.println("  元素: " + num),
                err -> err.printStackTrace(),
                () -> System.out.println("  订阅者1完成")
        );
        disposable.dispose();

        // 继续发送元素
        processor.onNext(4); // 缓存变为 [3, 4]

        // 第二个订阅者：会收到最新缓存的2个元素
        System.out.println("\n订阅者2接收：");
        processor.subscribe(
                num -> System.out.println("  元素: " + num),
                err -> err.printStackTrace(),
                () -> System.out.println("  订阅者2完成")
        );

        // 标记流完成
        processor.onComplete();
    }
}
