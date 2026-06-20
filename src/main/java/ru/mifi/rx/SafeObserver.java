package ru.mifi.rx;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Обёртка над {@link Observer}, гарантирующая однократное завершение потока.
 */
final class SafeObserver<T> implements Observer<T>, Disposable {

    private final Observer<T> downstream;
    private final AtomicBoolean terminated = new AtomicBoolean(false);
    private final AtomicBoolean disposed = new AtomicBoolean(false);
    private volatile Disposable upstream;

    SafeObserver(Observer<T> downstream) {
        this.downstream = downstream;
    }

    void setUpstream(Disposable upstream) {
        this.upstream = upstream;
    }

    @Override
    public void onNext(T item) {
        if (isTerminated()) {
            return;
        }
        try {
            downstream.onNext(item);
        } catch (Throwable error) {
            onError(error);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (!terminated.compareAndSet(false, true)) {
            return;
        }
        dispose();
        downstream.onError(t);
    }

    @Override
    public void onComplete() {
        if (!terminated.compareAndSet(false, true)) {
            return;
        }
        downstream.onComplete();
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            Disposable current = upstream;
            if (current != null) {
                current.dispose();
            }
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }

    private boolean isTerminated() {
        return terminated.get() || disposed.get();
    }
}
