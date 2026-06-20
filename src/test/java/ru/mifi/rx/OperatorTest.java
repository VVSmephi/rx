package ru.mifi.rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class OperatorTest {

    @Test
    void mapTransformsValues() {
        List<Integer> values = new ArrayList<>();

        Observable.just(1, 2, 3)
                .map(String::valueOf)
                .map(Integer::parseInt)
                .map(n -> n * 10)
                .subscribe(collect(values));

        assertEquals(List.of(10, 20, 30), values);
    }

    @Test
    void mapErrorIsPropagated() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.just(1, 2, 3)
                .map(n -> {
                    if (n == 2) {
                        throw new ArithmeticException("division");
                    }
                    return n;
                })
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                    }

                    @Override
                    public void onError(Throwable t) {
                        error.set(t);
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertInstanceOf(ArithmeticException.class, error.get());
    }

    @Test
    void filterKeepsMatchingElements() {
        List<Integer> values = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(n -> n % 2 == 0)
                .subscribe(collect(values));

        assertEquals(List.of(2, 4, 6), values);
    }

    @Test
    void flatMapMergesInnerStreams() {
        List<Integer> values = new ArrayList<>();

        Observable.just("a", "b")
                .flatMap(value -> Observable.just(value.length(), value.length() * 2))
                .subscribe(collect(values));

        assertEquals(List.of(1, 2, 1, 2), values);
    }

    @Test
    void flatMapErrorFromInnerStreamIsPropagated() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.just(1)
                .flatMap(n -> Observable.<Object>create(observer -> {
                    observer.onError(new IllegalArgumentException("inner"));
                    return Disposables.empty();
                }))
                .subscribe(new Observer<Object>() {
                    @Override
                    public void onNext(Object item) {
                    }

                    @Override
                    public void onError(Throwable t) {
                        error.set(t);
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertInstanceOf(IllegalArgumentException.class, error.get());
    }

    @Test
    void flatMapCanBeDisposed() {
        List<Integer> values = new ArrayList<>();

        Disposable disposable = Observable.just(1, 2, 3)
                .flatMap(n -> Observable.<Integer>create(observer -> {
                    observer.onNext(n);
                    observer.onNext(n * 10);
                    observer.onComplete();
                    return Disposables.empty();
                }))
                .subscribe(collect(values));

        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

    private static <T> Observer<T> collect(List<T> target) {
        return new Observer<T>() {
            @Override
            public void onNext(T item) {
                target.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail(t);
            }

            @Override
            public void onComplete() {
            }
        };
    }
}
