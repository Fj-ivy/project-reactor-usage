package com.ivy.rp.demo.sinks;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * @author fangjie33
 * @date 2025/10/26 14:35
 * @description
 */
public class McpJavaUsedExample {


    public static void main(String[] args) {
        StdioMcpSessionTransport stdioMcpSessionTransport = new StdioMcpSessionTransport(System.out);
        stdioMcpSessionTransport.initProcessing();


        stdioMcpSessionTransport.sendMessage("sendMessage").subscribe();
    }

    private static class StdioMcpSessionTransport {

        private final AtomicBoolean isClosing = new AtomicBoolean(false);
        private final Sinks.Many<String> inboundSink;

        private final Sinks.Many<String> outboundSink;

        private final AtomicBoolean isStarted = new AtomicBoolean(false);

        /**
         * Scheduler for handling inbound messages
         */
        private final Scheduler inboundScheduler;

        /**
         * Scheduler for handling outbound messages
         */
        private final Scheduler outboundScheduler;

        private final Sinks.One<Void> outboundReady = Sinks.one();

        private OutputStream outputStream;

        public StdioMcpSessionTransport(OutputStream outputStream) {
            this.outputStream = outputStream;

            this.inboundSink = Sinks.many().unicast().onBackpressureBuffer();
            this.outboundSink = Sinks.many().unicast().onBackpressureBuffer();

            // Use bounded schedulers for better resource management
            this.inboundScheduler = Schedulers.fromExecutorService(Executors.newSingleThreadExecutor(),
                    "stdio-inbound");
            this.outboundScheduler = Schedulers.fromExecutorService(Executors.newSingleThreadExecutor(),
                    "stdio-outbound");
        }

        public Mono<Void> sendMessage(String message) {
            return outboundReady.asMono()
                    .then(Mono.defer(() -> {
                        if (outboundSink.tryEmitNext(message).isSuccess()) {
                            return Mono.empty();
                        } else {
                            return Mono.error(new RuntimeException("Failed to enqueue message"));
                        }
                    }));
        }

        private void initProcessing() {
//            handleIncomingMessages();
//            startInboundProcessing();
            startOutboundProcessing();
        }

        private void handleIncomingMessages() {
            this.inboundSink.asFlux()
                    .flatMap(message -> {
                        System.out.println("接收到消息:" + message);
                        return Mono.just(message);
                    })
                    .doOnTerminate(() -> {
                        // The outbound processing will dispose its scheduler upon completion
                        this.outboundSink.tryEmitComplete();
                        this.inboundScheduler.dispose();
                    }).subscribe();
        }

        /**
         * Starts the inbound processing thread that reads JSON-RPC messages from stdin.
         * Messages are deserialized and passed to the session for handling.
         */
        private void startInboundProcessing() {
            if (isStarted.compareAndSet(false, true)) {
                this.inboundScheduler.schedule(() -> {
                    BufferedReader reader = null;
                    try {
                        reader = new BufferedReader(new InputStreamReader(System.in));
                        while (!isClosing.get()) {
                            try {
                                String line = reader.readLine();
                                if (line == null || isClosing.get()) {
                                    break;
                                }
                                try {
                                    if (!this.inboundSink.tryEmitNext(line).isSuccess()) {
                                        // logIfNotClosing("Failed to enqueue message");
                                        break;
                                    }

                                } catch (Exception e) {
                                    break;
                                }
                            } catch (IOException e) {
                                break;
                            }
                        }
                    } catch (Exception e) {
                    } finally {
                        inboundSink.tryEmitComplete();
                    }
                });
            }
        }

        /**
         * Starts the outbound processing thread that writes JSON-RPC messages to stdout.
         * Messages are serialized to JSON and written with a newline delimiter.
         */
        private void startOutboundProcessing() {
            Function<Flux<String >, Flux<String>> outboundConsumer = messages -> messages // @formatter:off
                    .doOnSubscribe(subscription -> outboundReady.tryEmitValue(null))
                    .publishOn(outboundScheduler)
                    .handle((message, sink) -> {
                        if (message != null && !isClosing.get()) {
                            try {

                                synchronized (outputStream) {
                                    outputStream.write(message.getBytes(StandardCharsets.UTF_8));
                                    outputStream.write("\n".getBytes(StandardCharsets.UTF_8));
                                    outputStream.flush();
                                }
                                sink.next(message);
                            }
                            catch (IOException e) {
                                if (!isClosing.get()) {
                                    sink.error(new RuntimeException(e));
                                }
                                else {
                                }
                            }
                        }
                        else if (isClosing.get()) {
                            sink.complete();
                        }
                    })
                    .doOnComplete(() -> {
                        isClosing.set(true);
                        outboundScheduler.dispose();
                    })
                    .doOnError(e -> {
                        if (!isClosing.get()) {
                            isClosing.set(true);
                            outboundScheduler.dispose();
                        }
                    })
                    .map(msg -> (String) msg);

            outboundConsumer.apply(outboundSink.asFlux()).subscribe();
        } // @formatter:on

    }
}
