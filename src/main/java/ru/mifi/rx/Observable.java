package ru.mifi.rx;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Реактивный поток данных с поддержкой операторов преобразования и планировщиков.
 *
 * @param <T> тип элементов потока
 */
public class Observable<T> {

    private final OnSubscribe<T> onSubscribe;

    protected Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    /**
     * Создаёт {@link Observable} с пользовательской логикой эмиссии.
     */
    public static <T> Observable<T> create(OnSubscribe<T> onSubscribe) {
        return new Observable<>(onSubscribe);
    }

    /**
     * Создаёт поток из последовательности значений.
     */
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
            return Disposables.empty();
        });
    }

    /**
     * Создаёт поток из коллекции значений.
     */
    public static <T> Observable<T> fromIterable(Iterable<T> source) {
        return create(observer -> {
            for (T item : source) {
                observer.onNext(item);
            }
            observer.onComplete();
            return Disposables.empty();
        });
    }

    /**
     * Подписывает наблюдателя на поток и возвращает {@link Disposable} для отмены.
     */
    public Disposable subscribe(Observer<T> observer) {
        SafeObserver<T> safeObserver = new SafeObserver<>(observer);
        try {
            Disposable upstream = onSubscribe.subscribe(safeObserver);
            safeObserver.setUpstream(upstream);
        } catch (Throwable error) {
            safeObserver.onError(error);
        }
        return safeObserver;
    }

    /**
     * Преобразует каждый элемент потока с помощью функции {@code mapper}.
     */
    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    downstream.onNext(mapper.apply(item));
                } catch (Throwable error) {
                    onError(error);
                }
            }

            @Override
            public void onError(Throwable t) {
                downstream.onError(t);
            }

            @Override
            public void onComplete() {
                downstream.onComplete();
            }
        }));
    }

    /**
     * Пропускает только элементы, удовлетворяющие предикату.
     */
    public Observable<T> filter(Predicate<T> predicate) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    if (predicate.test(item)) {
                        downstream.onNext(item);
                    }
                } catch (Throwable error) {
                    onError(error);
                }
            }

            @Override
            public void onError(Throwable t) {
                downstream.onError(t);
            }

            @Override
            public void onComplete() {
                downstream.onComplete();
            }
        }));
    }

    /**
     * Преобразует каждый элемент в новый {@link Observable} и объединяет результаты.
     */
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(downstream -> {
            AtomicBoolean cancelled = new AtomicBoolean(false);
            AtomicInteger activeInner = new AtomicInteger(1);
            AtomicBoolean sourceCompleted = new AtomicBoolean(false);
            List<Disposable> innerSubscriptions = new CopyOnWriteArrayList<>();

            Observer<R> innerObserver = new Observer<R>() {
                @Override
                public void onNext(R item) {
                    if (!cancelled.get()) {
                        downstream.onNext(item);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (cancelled.compareAndSet(false, true)) {
                        disposeAll(innerSubscriptions);
                        downstream.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (activeInner.decrementAndGet() == 0 && sourceCompleted.get() && !cancelled.get()) {
                        downstream.onComplete();
                    }
                }
            };

            Disposable upstream = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (cancelled.get()) {
                        return;
                    }
                    activeInner.incrementAndGet();
                    try {
                        Observable<R> inner = mapper.apply(item);
                        Disposable innerDisposable = inner.subscribe(innerObserver);
                        innerSubscriptions.add(innerDisposable);
                    } catch (Throwable error) {
                        onError(error);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (cancelled.compareAndSet(false, true)) {
                        disposeAll(innerSubscriptions);
                        downstream.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    sourceCompleted.set(true);
                    if (activeInner.decrementAndGet() == 0 && !cancelled.get()) {
                        downstream.onComplete();
                    }
                }
            });

            return new SubscriptionDisposable(() -> {
                if (cancelled.compareAndSet(false, true)) {
                    upstream.dispose();
                    disposeAll(innerSubscriptions);
                }
            });
        });
    }

    /**
     * Выполняет подписку на исходный поток в потоке планировщика.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(downstream -> {
            AtomicBoolean cancelled = new AtomicBoolean(false);
            AtomicReferenceHolder<Disposable> upstream = new AtomicReferenceHolder<>();

            scheduler.execute(() -> {
                if (!cancelled.get()) {
                    upstream.set(subscribe(downstream));
                }
            });

            return new SubscriptionDisposable(() -> {
                if (cancelled.compareAndSet(false, true)) {
                    Disposable disposable = upstream.get();
                    if (disposable != null) {
                        disposable.dispose();
                    }
                }
            });
        });
    }

    /**
     * Переносит обработку событий {@code onNext/onError/onComplete} в поток планировщика.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                scheduler.execute(() -> downstream.onNext(item));
            }

            @Override
            public void onError(Throwable t) {
                scheduler.execute(() -> downstream.onError(t));
            }

            @Override
            public void onComplete() {
                scheduler.execute(() -> downstream.onComplete());
            }
        }));
    }

    private static void disposeAll(List<Disposable> disposables) {
        for (Disposable disposable : disposables) {
            disposable.dispose();
        }
        disposables.clear();
    }

    private static final class AtomicReferenceHolder<V> {
        private volatile V value;

        void set(V value) {
            this.value = value;
        }

        V get() {
            return value;
        }
    }
}
