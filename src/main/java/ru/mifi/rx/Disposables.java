package ru.mifi.rx;

/**
 * Вспомогательные фабрики для {@link Disposable}.
 */
final class Disposables {

    private static final Disposable EMPTY = new Disposable() {
        @Override
        public void dispose() {
        }

        @Override
        public boolean isDisposed() {
            return false;
        }
    };

    private Disposables() {
    }

    static Disposable empty() {
        return EMPTY;
    }
}
