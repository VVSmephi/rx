package ru.mifi.rx;

/**
 * Представляет активную подписку, которую можно отменить.
 */
public interface Disposable {

    void dispose();

    boolean isDisposed();
}
