# Custom Rx — реактивная библиотека

Учебная реализация упрощённой версии RxJava с поддержкой паттерна «Наблюдатель», операторов преобразования, планировщиков потоков и отмены подписок.

## Структура проекта

```
src/main/java/ru/mifi/rx/
├── Observer.java              — интерфейс наблюдателя
├── Disposable.java            — отмена подписки
├── OnSubscribe.java           — фабрика источника данных
├── Observable.java            — реактивный поток и операторы
├── Scheduler.java             — интерфейс планировщика
├── IOThreadScheduler.java     — CachedThreadPool (I/O)
├── ComputationScheduler.java  — FixedThreadPool (CPU)
├── SingleThreadScheduler.java — один фоновый поток
├── Schedulers.java            — фабрика планировщиков
├── SafeObserver.java          — защита от повторного завершения
├── SubscriptionDisposable.java
├── Disposables.java
└── Main.java                  — демонстрация

src/test/java/ru/mifi/rx/
├── ObservableBasicTest.java
├── OperatorTest.java
├── SchedulerTest.java
└── DisposableTest.java
```

## Сборка и запуск

```bash
mvn test
mvn compile exec:java -Dexec.mainClass="ru.mifi.rx.Main"
```

---

## Отчёт

### 1. Архитектура системы

Библиотека построена вокруг **холодного** (`cold`) потока данных: события генерируются только после вызова `subscribe()`. Каждый оператор возвращает новый экземпляр `Observable`, не изменяя исходный — это обеспечивает композицию и повторное использование цепочек.

```mermaid
flowchart LR
    Source[OnSubscribe / create] --> Observable
    Observable --> map
    Observable --> filter
    Observable --> flatMap
    Observable --> subscribeOn
    Observable --> observeOn
    map --> Observer
    filter --> Observer
    flatMap --> Observer
    subscribeOn --> Observer
    observeOn --> Observer
    Observer --> onNext
    Observer --> onError
    Observer --> onComplete
```

**Observer** — контракт потребителя данных:
- `onNext(T)` — получение элемента;
- `onError(Throwable)` — терминальная ошибка;
- `onComplete()` — успешное завершение.

**Observable** инкапсулирует логику эмиссии через `OnSubscribe<T>`, который при подписке возвращает `Disposable` для управления жизненным циклом.

**SafeObserver** гарантирует, что после `onError` или `onComplete` downstream больше не получит событий, а также пробрасывает исключения из `onNext` в `onError`.

### 2. Операторы преобразования

| Оператор | Назначение | Поведение |
|----------|------------|-----------|
| `map(mapper)` | Преобразование типа/значения | Для каждого `onNext` вызывает функцию и передаёт результат дальше |
| `filter(predicate)` | Фильтрация | Пропускает только элементы, для которых предикат вернул `true` |
| `flatMap(mapper)` | Развёртывание вложенных потоков | Каждый элемент превращается в новый `Observable`; их события объединяются в один поток |
| `subscribeOn(scheduler)` | Поток подписки | Вызов `subscribe` и эмиссия источника выполняются в потоке планировщика |
| `observeOn(scheduler)` | Поток наблюдения | `onNext/onError/onComplete` доставляются в потоке планировщика |

Ошибки в пользовательских функциях (`map`, `filter`, `flatMap`) перехватываются и передаются в `onError`, после чего поток завершается.

### 3. Schedulers — принципы работы и применение

Интерфейс `Scheduler` абстрагирует выполнение `Runnable` в нужном контексте.

| Планировщик | Реализация | Когда использовать |
|-------------|------------|-------------------|
| `Schedulers.io()` | `Executors.newCachedThreadPool()` | Блокирующие I/O: сеть, файлы, БД. Потоки создаются по demand, переиспользуются |
| `Schedulers.computation()` | `FixedThreadPool(N)`, N = число ядер | CPU-bound вычисления, короткие задачи без блокировок |
| `Schedulers.single()` | `newSingleThreadExecutor()` | Последовательная обработка, общий фоновый «служебный» поток |

**subscribeOn** влияет на поток, в котором *начинается* работа источника. Если в цепочке несколько `subscribeOn`, эффективен только первый (как в RxJava).

**observeOn** переключает поток *доставки* событий downstream-наблюдателю. Каждый последующий `observeOn` может снова сменить поток.

Типичный сценарий для сетевого клиента:

```java
Observable.create(observer -> { /* HTTP-запрос */ })
    .subscribeOn(Schedulers.io())      // запрос в I/O-потоке
    .observeOn(Schedulers.single())    // обработка результата последовательно
    .subscribe(observer);
```

### 4. Disposable и обработка ошибок

`subscribe()` возвращает `Disposable`. Вызов `dispose()`:
- отменяет upstream-подписку;
- для `flatMap` — отменяет все активные внутренние подписки;
- предотвращает дальнейшую доставку событий.

Ошибки обрабатываются по контракту reactive streams:
1. Источник вызывает `observer.onError(throwable)`.
2. Исключение при создании источника перехватывается в `subscribe()`.
3. Исключение в операторе (`map`, `filter`) конвертируется в `onError`.
4. После `onError` вызовы `onNext` и `onComplete` игнорируются.

### 5. Тестирование

Покрыты основные сценарии:

| Тест-класс | Что проверяется |
|------------|-----------------|
| `ObservableBasicTest` | `create`, `just`, доставка ошибок, исключения при создании |
| `OperatorTest` | `map`, `filter`, `flatMap`, propagation ошибок |
| `SchedulerTest` | `subscribeOn`, `observeOn`, работа I/O-планировщика |
| `DisposableTest` | отмена подписки, прерывание `subscribeOn` |

Запуск: `mvn test`.

### 6. Примеры использования

**Простой поток:**

```java
Observable.just(1, 2, 3)
    .subscribe(new Observer<Integer>() {
        public void onNext(Integer item) { System.out.println(item); }
        public void onError(Throwable t) { t.printStackTrace(); }
        public void onComplete() { System.out.println("done"); }
    });
```

**Цепочка операторов:**

```java
Observable.just(1, 2, 3, 4, 5)
    .filter(n -> n % 2 == 0)
    .map(n -> n * n)
    .subscribe(observer);
```

**Асинхронная подписка:**

```java
Observable.create(observer -> {
        observer.onNext(fetchData());
        observer.onComplete();
        return Disposables.empty();
    })
    .subscribeOn(Schedulers.io())
    .observeOn(Schedulers.computation())
    .subscribe(observer);
```

**flatMap для вложенных запросов:**

```java
Observable.just("id-1", "id-2")
    .flatMap(id -> loadById(id))
    .subscribe(observer);
```

**Отмена подписки:**

```java
Disposable subscription = observable.subscribe(observer);
// ...
subscription.dispose();
```

---

## Ключевые отличия от полноценной RxJava

Реализация намеренно упрощена для учебных целей:
- нет backpressure;
- нет `Subject`, `ConnectableObservable`, `debounce`, `zip` и др.;
- `observeOn` не использует внутреннюю очередь с лимитом;
- планировщики — singleton на всё приложение.

Для production-задач рекомендуется RxJava 3 / Project Reactor, но данная библиотека демонстрирует фундаментальные принципы реактивного программирования на Java.
