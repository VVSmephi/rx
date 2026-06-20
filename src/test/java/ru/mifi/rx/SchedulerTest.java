package ru.mifi.rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerTest {

    @Test
    void subscribeOnRunsSubscriptionInSchedulerThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> threads = Collections.synchronizedList(new ArrayList<>());

        Observable.<Integer>create(observer -> {
            threads.add(Thread.currentThread().getName());
            observer.onNext(1);
            observer.onComplete();
            latch.countDown();
            return Disposables.empty();
        })
                .subscribeOn(Schedulers.io())
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        threads.add(Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertFalse(threads.isEmpty());
        assertTrue(threads.get(0).startsWith("rx-io-"), "subscribeOn must use io scheduler thread");
    }

    @Test
    void observeOnDeliversEventsInSchedulerThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> threads = Collections.synchronizedList(new ArrayList<>());

        Observable.just(1)
                .observeOn(Schedulers.computation())
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        threads.add(Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertEquals(1, threads.size());
        assertTrue(threads.get(0).startsWith("rx-computation-"));
    }

    @Test
    void subscribeOnAndObserveOnUseDifferentThreads() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> threads = Collections.synchronizedList(new ArrayList<>());

        Observable.<Integer>create(observer -> {
            threads.add("source:" + Thread.currentThread().getName());
            observer.onNext(42);
            observer.onComplete();
            return Disposables.empty();
        })
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single())
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        threads.add("consumer:" + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertEquals(2, threads.size());
        assertTrue(threads.get(0).contains("rx-io-"));
        assertTrue(threads.get(1).contains("rx-single"));
    }

    @Test
    void ioSchedulerExecutesTasksConcurrently() throws InterruptedException {
        CountDownLatch start = new CountDownLatch(2);
        CountDownLatch done = new CountDownLatch(2);
        Scheduler scheduler = Schedulers.io();

        for (int i = 0; i < 2; i++) {
            scheduler.execute(() -> {
                start.countDown();
                try {
                    start.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                done.countDown();
            });
        }

        assertTrue(done.await(3, TimeUnit.SECONDS));
    }
}
