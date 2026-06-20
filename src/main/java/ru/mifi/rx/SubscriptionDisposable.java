package ru.mifi.rx;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Простая реализация {@link Disposable} на основе флага отмены.
 */
final class SubscriptionDisposable implements Disposable {

    private final AtomicBoolean disposed = new AtomicBoolean(false);
    private final Runnable onDispose;

    SubscriptionDisposable(Runnable onDispose) {
        this.onDispose = onDispose;
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true) && onDispose != null) {
            onDispose.run();
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
