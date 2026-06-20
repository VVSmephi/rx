package ru.mifi.rx;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Демонстрация возможностей библиотеки custom-rx.
 */
public final class Main {

    public static void main(String[] args) throws InterruptedException {
        demoBasicStream();
        demoOperators();
        demoSchedulers();
        demoFlatMapAndErrors();
    }

    private static void demoBasicStream() throws InterruptedException {
        System.out.println("=== Базовый поток ===");
        CountDownLatch latch = new CountDownLatch(1);
        List<Integer> values = new ArrayList<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(10);
            observer.onNext(20);
            observer.onComplete();
            return Disposables.empty();
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                values.add(item);
                System.out.println("onNext: " + item);
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("onError: " + t.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("onComplete, values=" + values);
                latch.countDown();
            }
        });

        latch.await(2, TimeUnit.SECONDS);
    }

    private static void demoOperators() throws InterruptedException {
        System.out.println("\n=== map + filter ===");
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
                .filter(n -> n % 2 == 0)
                .map(n -> "even-" + n)
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println(t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        latch.await(2, TimeUnit.SECONDS);
    }

    private static void demoSchedulers() throws InterruptedException {
        System.out.println("\n=== subscribeOn + observeOn ===");
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<String>create(observer -> {
            System.out.println("source thread: " + Thread.currentThread().getName());
            observer.onNext("payload");
            observer.onComplete();
            return Disposables.empty();
        })
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single())
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("consumer thread: " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println(t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        latch.await(3, TimeUnit.SECONDS);
    }

    private static void demoFlatMapAndErrors() throws InterruptedException {
        System.out.println("\n=== flatMap + обработка ошибок ===");
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just("user-1", "user-2")
                .flatMap(userId -> Observable.<String>create(observer -> {
                    if ("user-2".equals(userId)) {
                        observer.onError(new RuntimeException("user not found"));
                        return Disposables.empty();
                    }
                    observer.onNext("profile:" + userId);
                    observer.onComplete();
                    return Disposables.empty();
                }))
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("handled error: " + t.getMessage());
                        latch.countDown();
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        latch.await(2, TimeUnit.SECONDS);
    }
}
