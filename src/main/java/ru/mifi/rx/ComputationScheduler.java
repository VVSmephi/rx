package ru.mifi.rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Планировщик для CPU-bound задач на базе {@link Executors#newFixedThreadPool(int)}.
 */
public final class ComputationScheduler implements Scheduler {

    private static final int POOL_SIZE = Math.max(2, Runtime.getRuntime().availableProcessors());

    private static final ThreadFactory THREAD_FACTORY = new ThreadFactory() {
        private final AtomicInteger counter = new AtomicInteger();

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "rx-computation-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    };

    private static final ExecutorService EXECUTOR = Executors.newFixedThreadPool(POOL_SIZE, THREAD_FACTORY);

    @Override
    public void execute(Runnable task) {
        EXECUTOR.execute(task);
    }
}
