package ru.mifi.rx;

/**
 * Планировщик выполнения задач в отдельном потоке или пуле потоков.
 */
public interface Scheduler {

    void execute(Runnable task);
}
