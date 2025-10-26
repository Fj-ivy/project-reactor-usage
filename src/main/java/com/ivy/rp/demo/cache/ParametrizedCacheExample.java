package com.ivy.rp.demo.cache;

import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ParametrizedCacheExample {
    // 缓存容器：key为参数，value为缓存的Mono结果
    private final Map<Long, Mono<User>> userCache = new ConcurrentHashMap<>();

    // 模拟数据库查询（可能成功或失败）
    private Mono<User> fetchUserFromDatabase(Long id) {
        return Mono.fromSupplier(() -> {
            System.out.println("执行数据库查询: id = " + id);
            // 模拟耗时操作
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            // 模拟偶尔失败（id=999时返回错误）
            if (id == 999) {
                throw new RuntimeException("用户不存在: " + id);
            }
            return new User(id, "用户" + id);
        }).doOnSuccess(u -> System.out.println("查询到user数据: " + u));
    }

    // 带参数缓存的查询方法（修复递归更新问题）
    public Mono<User> findUserById(Long id) {
        // 先尝试从缓存获取
        Mono<User> cached = userCache.get(id);
        if (cached != null) {
            return cached;
        }

        // 双重检查锁：避免并发情况下重复创建Mono
        synchronized (userCache) {
            cached = userCache.get(id);
            if (cached != null) {
                return cached;
            }

            // 创建新的Mono并缓存
            Mono<User> newMono = createCachedUserMono(id);
            userCache.put(id, newMono);
            return newMono;
        }
    }

    // 创建带缓存策略的Mono
    private Mono<User> createCachedUserMono(Long id) {
        return fetchUserFromDatabase(id)
                // 缓存配置：正常结果缓存5分钟，错误结果缓存1分钟
                .cache(
                        // 正常结果的超时时间（5分钟）
                        user -> Duration.ofMinutes(5),
                        // 错误结果的超时时间（1分钟）
                        error -> Duration.ofMinutes(1),
                        () -> Duration.ofMillis(500)
                );
    }

    public static void main(String[] args) throws InterruptedException {
        ParametrizedCacheExample example = new ParametrizedCacheExample();


        // 测试正常结果缓存
        System.out.println("第一次查询id=1:");
        example.findUserById(1L).subscribe(
                user -> System.out.println("结果: " + user),
                err -> System.err.println("错误: " + err)
        );

        Thread.sleep(1000);
        System.out.println("\n第二次查询id=1（应走缓存）:");
        example.findUserById(1L).subscribe(
                user -> System.out.println("结果: " + user),
                err -> System.err.println("错误: " + err)
        );

        // 测试错误结果缓存
        Thread.sleep(1000);
        System.out.println("\n第一次查询id=999（预期错误）:");
        example.findUserById(999L).subscribe(
                user -> System.out.println("结果: " + user),
                err -> System.err.println("错误: " + err)
        );

        Thread.sleep(1000);
        System.out.println("\n第二次查询id=999（应走错误缓存）:");
        example.findUserById(999L).subscribe(
                user -> System.out.println("结果: " + user),
                err -> System.err.println("错误: " + err)
        );
    }

    static class User {
        private final Long id;
        private final String name;

        public User(Long id, String name) {
            this.id = id;
            this.name = name;
        }

        @Override
        public String toString() {
            return "User{id=" + id + ", name='" + name + "'}";
        }
    }
}
