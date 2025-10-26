package com.ivy.rp.demo.api;

import reactor.core.publisher.Flux;

import java.util.Arrays;
import java.util.Random;

public class ConnectionUsingExample implements AutoCloseable {
    private final Random rnd = new Random();
    // 模拟I/O操作
    public Iterable<String> getData() {
        if (rnd.nextInt(10) <3) {
            throw new RuntimeException("Communication error");
        }
        return Arrays.asList("Some", "data");
    }

    @Override
    public void close()  {
        System.out.println("IO Connection closed");
    }

    public static ConnectionUsingExample newConnection() {
        System.out.println("IO Connection created");
        return new ConnectionUsingExample();
    }


//    static <T, D> Flux<T> using(
//            Callable<? extends D> resourceSupplier, // 1. 资源创建（同步）
//            Function<? super D, ? extends Publisher<? extends T>> resourceUsage, // 2. 资源使用
//            Consumer<? super D> resourceCleanup // 3. 资源释放（同步）
//    )
    public static void main(String[] args) {
//        try (Connection conn = Connection.newConnection()){
//            conn.getData().forEach(data -> log.info("Received data: " + data));
//        }catch (Exception e){
//            log.info("IO Connection error" + e.getMessage());
//        }

        Flux.using(
                ConnectionUsingExample::newConnection,
                        connectionUsingExample -> {
                    return Flux.fromIterable(connectionUsingExample.getData());
                },
                ConnectionUsingExample::close
        )
                .subscribe(
                data -> System.out.println("Received data: " + data),
                e -> System.err.println("Error: " + e.getMessage()),
                ()-> System.out.println("Stream finished"));
    }
}
