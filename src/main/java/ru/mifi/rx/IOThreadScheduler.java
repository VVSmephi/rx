package ru.mifi.rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Планировщик для I/O-операций на базе {@link Executors#newCachedThreadPool()}.
 */
public final class IOThreadScheduler implements Scheduler {

    private static final ThreadFactory THREAD_FACTORY = new ThreadFactory() {
        private final AtomicInteger counter = new AtomicInteger();

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "rx-io-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    };

    private static final ExecutorService EXECUTOR = Executors.newCachedThreadPool(THREAD_FACTORY);

    @Override
    public void execute(Runnable task) {
        EXECUTOR.execute(task);
    }
}
