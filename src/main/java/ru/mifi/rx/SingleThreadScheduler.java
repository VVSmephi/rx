package ru.mifi.rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

/**
 * Планировщик с единственным фоновым потоком.
 */
public final class SingleThreadScheduler implements Scheduler {

    private static final ThreadFactory THREAD_FACTORY = runnable -> {
        Thread thread = new Thread(runnable, "rx-single");
        thread.setDaemon(true);
        return thread;
    };

    private static final ExecutorService EXECUTOR = Executors.newSingleThreadExecutor(THREAD_FACTORY);

    @Override
    public void execute(Runnable task) {
        EXECUTOR.execute(task);
    }
}
