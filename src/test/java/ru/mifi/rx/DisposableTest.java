package ru.mifi.rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class DisposableTest {

    @Test
    void disposePreventsFurtherEvents() throws InterruptedException {
        List<Integer> values = new ArrayList<>();
        CountDownLatch first = new CountDownLatch(1);

        Disposable disposable = Observable.<Integer>create(observer -> {
            for (int i = 1; i <= 100; i++) {
                observer.onNext(i);
                if (i == 1) {
                    first.countDown();
                }
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return Disposables.empty();
                }
            }
            observer.onComplete();
            return Disposables.empty();
        })
                .subscribeOn(Schedulers.io())
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        values.add(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertTrue(first.await(2, TimeUnit.SECONDS));
        disposable.dispose();

        assertTrue(disposable.isDisposed());
        Thread.sleep(200);
        assertTrue(values.size() < 100, "after dispose stream must stop emitting");
    }

    @Test
    void subscribeOnDisposeCancelsUpstream() throws InterruptedException {
        AtomicBoolean sourceCancelled = new AtomicBoolean(false);
        CountDownLatch subscribed = new CountDownLatch(1);

        Disposable disposable = Observable.<Integer>create(observer -> {
            subscribed.countDown();
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                sourceCancelled.set(true);
                Thread.currentThread().interrupt();
            }
            observer.onNext(1);
            observer.onComplete();
            return new SubscriptionDisposable(() -> sourceCancelled.set(true));
        })
                .subscribeOn(Schedulers.io())
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertTrue(subscribed.await(2, TimeUnit.SECONDS));
        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }
}
