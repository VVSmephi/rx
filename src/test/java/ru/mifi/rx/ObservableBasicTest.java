package ru.mifi.rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ObservableBasicTest {

    @Test
    void createEmitsAllItemsAndCompletes() {
        List<Integer> values = new ArrayList<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
            return Disposables.empty();
        }).subscribe(new TestObserver<>(values));

        assertEquals(List.of(1, 2, 3), values);
    }

    @Test
    void justEmitsProvidedValues() {
        List<String> values = new ArrayList<>();
        Observable.just("a", "b", "c").subscribe(new TestObserver<>(values));
        assertEquals(List.of("a", "b", "c"), values);
    }

    @Test
    void errorIsDeliveredToObserver() {
        RuntimeException error = new RuntimeException("boom");
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onError(error);
            observer.onNext(2);
            return Disposables.empty();
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
            }

            @Override
            public void onError(Throwable t) {
                received.set(t);
            }

            @Override
            public void onComplete() {
                fail("onComplete must not be called after onError");
            }
        });

        assertSame(error, received.get());
    }

    @Test
    void exceptionDuringCreateIsDeliveredAsError() {
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.create(observer -> {
            throw new IllegalStateException("create failed");
        }).subscribe(new Observer<Object>() {
            @Override
            public void onNext(Object item) {
            }

            @Override
            public void onError(Throwable t) {
                received.set(t);
            }

            @Override
            public void onComplete() {
            }
        });

        assertInstanceOf(IllegalStateException.class, received.get());
        assertEquals("create failed", received.get().getMessage());
    }

    @Test
    void disposeStopsFurtherEventsFromFlatMap() {
        List<Integer> values = new ArrayList<>();
        AtomicReference<Disposable> subscription = new AtomicReference<>();

        subscription.set(Observable.just(1, 2, 3, 4, 5)
                .flatMap(n -> Observable.<Integer>create(observer -> {
                    observer.onNext(n);
                    observer.onComplete();
                    return Disposables.empty();
                }))
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        values.add(item);
                        if (values.size() == 2) {
                            subscription.get().dispose();
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onComplete() {
                    }
                }));

        assertTrue(subscription.get().isDisposed());
        assertEquals(2, values.size());
    }

    private static final class TestObserver<T> implements Observer<T> {
        private final List<T> values;
        private boolean completed;

        private TestObserver(List<T> values) {
            this.values = values;
        }

        @Override
        public void onNext(T item) {
            values.add(item);
        }

        @Override
        public void onError(Throwable t) {
            fail(t);
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }
}
