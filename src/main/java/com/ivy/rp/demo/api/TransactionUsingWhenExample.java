package com.ivy.rp.demo.api;

import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Random;

public class TransactionUsingWhenExample {
    private static final Random random = new Random();
    private final int id;

    public TransactionUsingWhenExample(int id) {
        this.id = id;
        System.out.println("Creating transaction with id " + id);
    }

    public static Mono<TransactionUsingWhenExample> beginTransaction() {
        return Mono.defer(() ->
                Mono.just(new TransactionUsingWhenExample(random.nextInt(1000)))
        );
    }

    public Flux<String> insertRows(Publisher<String> rows) {
        return Flux.from(rows)
                .delayElements(Duration.ofMillis(100))
                .flatMap(r -> {
                    if (random.nextInt(10) < 2) {
                        return Mono.error(new RuntimeException("Error inserting row: " + r));
                    } else {
                        return Mono.just("Inserted: " + r);
                    }
                });
    }

    public Mono<Void> commit() {
        return Mono.defer(() -> {
            System.out.println("Committing transaction with id " + id);
            return random.nextBoolean() ?
                    Mono.empty() :
                    Mono.error(new RuntimeException("Commit failed (conflict) for transaction " + id));
        });
    }

    public Mono<Void> rollback() {
        return Mono.defer(() -> {
            System.out.println("Rolling back transaction with id " + id);
            return random.nextBoolean() ?
                    Mono.empty() :
                    Mono.error(new RuntimeException("Rollback failed (connection error) for transaction " + id));
        });
    }

    public Mono<Void> close() {
        return Mono.fromRunnable(() ->
                System.out.println("Closing transaction resource with id " + id)
        );
    }

    // 统一的资源释放逻辑：处理提交/回滚和关闭连接
    private static Mono<Void> cleanup(TransactionUsingWhenExample transactionUsingWhenExample, Throwable error) {
        // 根据是否有错误决定提交还是回滚
        Mono<Void> txOperation = (error == null) ? transactionUsingWhenExample.commit() : transactionUsingWhenExample.rollback();

        // 先执行事务操作，再关闭资源
        return txOperation.then(transactionUsingWhenExample.close())
                // 处理事务操作本身可能出现的错误
                .onErrorResume(e -> {
                    System.err.println("事务操作失败: " + e.getMessage());
                    return transactionUsingWhenExample.close(); // 确保即使事务操作失败，资源也会关闭
                });
    }

    public static void main(String[] args) throws InterruptedException {
        // 正确的usingWhen四参数重载：确保所有函数返回值类型匹配
        Flux<String> transactionFlux = Flux.usingWhen(
                // 1. 资源提供者：返回Mono<Transaction>
                TransactionUsingWhenExample.beginTransaction(),
                // 2. 资源使用者：接收Transaction，返回Flux<String>
                transactionUsingWhenExample -> transactionUsingWhenExample.insertRows(Flux.just("A", "B", "C")),
                // 3. 正常释放：接收Transaction，返回Mono<Void>
                transactionUsingWhenExample -> Mono.defer(() -> cleanup(transactionUsingWhenExample, null))
                                .onErrorResume(error -> cleanup(transactionUsingWhenExample, error))
        );

        transactionFlux.subscribe(
                result -> System.out.println("处理结果: " + result),
                error -> System.err.println("发生错误: " + error.getMessage()),
                () -> System.out.println("事务流程正常结束")
        );

        // 等待异步操作完成
        Thread.sleep(2000);
    }
}
