package ru.mifi.rx;

/**
 * Логика создания и эмиссии элементов {@link Observable}.
 *
 * @param <T> тип элементов потока
 */
@FunctionalInterface
public interface OnSubscribe<T> {

    Disposable subscribe(Observer<T> observer);
}
