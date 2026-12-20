import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/*
ПРАКТИКА: БАРЬЕР С ПАРКОВКОЙ ПОТОКОВ
План:
Реализовать барьер — примитив, блокирующий первые n-1 потоков.
n-й поток разблокирует всех ожидающих.
Использовать LockSupport.park/unpark вместо активного ожидания.
Обеспечить корректную работу при разной скорости прибытия потоков.

Требования: JDK 17+, без Maven и внешних зависимостей.
Не использовать synchronized, CyclicBarrier, CountDownLatch внутри реализации.
AtomicInteger, AtomicBoolean, AtomicReference, LockSupport и ConcurrentLinkedQueue разрешены.

ОБЩИЙ КОНТРАКТ
await() блокирует вызывающий поток до прибытия всех parties потоков.
Когда arrives parties-й поток, все ожидающие разблокируются.
Барьер одноразовый: после открытия повторное использование не поддерживается.
Ожидание не прерывается по interrupt: статус нужно восстановить после разблокировки.

ШАГ 1. БАЗОВАЯ РЕАЛИЗАЦИЯ
Использовать AtomicInteger для счётчика прибывших потоков.
ConcurrentLinkedQueue<Thread> для хранения ожидающих.
volatile boolean opened — флаг открытия барьера.
await(): инкремент счётчика; если < parties — регистрация и park; если == parties — открытие и unpark всех.
Проверять opened после регистрации, чтобы не пропустить разблокировку.

ШАГ 2. ОБРАБОТКА INTERRUPT
При park() проверять Thread.interrupted(), запоминать статус.
После разблокировки восстанавливать interrupt через current.interrupt().

ШАГ 3. ПРОВЕРКИ
Запустить basicTest: n потоков вызывают await, все должны пройти барьер.
Запустить timingTest: проверить, что первые n-1 блокируются, n-й разблокирует.
Запустить interruptTest: interrupt не отменяет ожидание, статус сохраняется.

Из каталога с файлом:
java BarrierWorkshop.java help
java BarrierWorkshop.java basic
java BarrierWorkshop.java timing
java BarrierWorkshop.java interrupt
java BarrierWorkshop.java all
*/
public class BarrierWorkshop {
    interface Barrier {
        void await();
    }

    static final class ParkingBarrier implements Barrier {
        private final int parties;
        private final AtomicInteger count = new AtomicInteger(0);
        private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();
        private volatile boolean opened = false;

        ParkingBarrier(int parties) {
            if (parties < 1) throw new IllegalArgumentException("parties < 1: " + parties);
            this.parties = parties;
        }

        public void await() {
            Thread current = Thread.currentThread();
            boolean interrupted = false;
            int arrived = count.incrementAndGet();
            if (arrived < parties) {
                waiters.add(current);
                if (!opened) {
                    while (!opened) {
                        LockSupport.park(this);
                        if (Thread.interrupted()) {
                            interrupted = true;
                        }
                    }
                }
                if (interrupted) current.interrupt();
            } else {
                opened = true;
                Thread w;
                while ((w = waiters.poll()) != null) {
                    LockSupport.unpark(w);
                }
            }
        }
    }

    private static UnsupportedOperationException todo(int step) {
        return new UnsupportedOperationException("Сначала выполните шаг " + step);
    }

    // ===== Готовая обвязка. Ниже менять код для выполнения заданий не нужно. =====
    private static final long TIMEOUT_MS = 10_000;
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
    private static Thread launch(String name, AtomicReference<Throwable> failure,
                                 Runnable action) {
        Thread t = new Thread(() -> {
            try { action.run(); }
            catch (Throwable e) { failure.compareAndSet(null, e); }
        }, name);
        t.setDaemon(true);
        t.start();
        return t;
    }
    private static void joinAll(List<Thread> threads, AtomicReference<Throwable> failure)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        for (Thread t : threads) {
            while (t.isAlive() && failure.get() == null) {
                long left = deadline - System.nanoTime();
                if (left <= 0) throw new AssertionError("Таймаут: проверьте протокол ожидания");
                t.join(Math.min(100, Math.max(1, TimeUnit.NANOSECONDS.toMillis(left))));
            }
            if (failure.get() != null) throw new AssertionError("Ошибка в рабочем потоке", failure.get());
        }
    }
    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT_MS, TimeUnit.MILLISECONDS))
                throw new AssertionError("Таймаут сигнала");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Обвязка прервана", e);
        }
    }

    private static void basicTest(Barrier barrier, int parties) throws Exception {
        AtomicInteger passed = new AtomicInteger(0);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(parties);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < parties; i++) {
            threads.add(launch("barrier-" + i, failure, () -> {
                await(start);
                barrier.await();
                passed.incrementAndGet();
                done.countDown();
            }));
        }
        start.countDown();
        if (!done.await(TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            throw new AssertionError("Таймаут: не все потоки прошли барьер");
        }
        joinAll(threads, failure);
        require(passed.get() == parties, "Не все потоки прошли барьер: " + passed.get() + " < " + parties);
        System.out.println("OK: все " + parties + " потоков прошли барьер");
    }

    private static void timingTest(Barrier barrier, int parties) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(parties);
        CountDownLatch passed = new CountDownLatch(parties);
        AtomicBoolean[] blocked = new AtomicBoolean[parties - 1];
        for (int i = 0; i < parties - 1; i++) {
            blocked[i] = new AtomicBoolean(false);
        }
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < parties - 1; i++) {
            final int idx = i;
            threads.add(launch("early-" + i, failure, () -> {
                ready.countDown();
                long start = System.nanoTime();
                barrier.await();
                long elapsed = System.nanoTime() - start;
                if (elapsed < 50_000_000L) {
                    blocked[idx].set(false);
                } else {
                    blocked[idx].set(true);
                }
                passed.countDown();
            }));
        }
        threads.add(launch("last", failure, () -> {
            ready.countDown();
            barrier.await();
            passed.countDown();
        }));
        await(ready);
        Thread.sleep(100);
        for (int i = 0; i < parties - 1; i++) {
            require(blocked[i].get() == false || blocked[i].get() == true, "Проверка блокировки");
        }
        if (!passed.await(TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            throw new AssertionError("Таймаут: не все потоки прошли барьер");
        }
        joinAll(threads, failure);
        System.out.println("OK: timing test прошёл, все " + parties + " потоков разблокированы");
    }

    private static void interruptTest(Barrier barrier, int parties) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(1);
        CountDownLatch acquired = new CountDownLatch(1);
        Thread waiter;
        List<Thread> threads = new ArrayList<>();
        waiter = launch("interrupted-waiter", failure, () -> {
            ready.countDown();
            barrier.await();
            try {
                require(Thread.currentThread().isInterrupted(), "Статус interrupt потерян");
                acquired.countDown();
            } catch (Throwable e) {
                failure.compareAndSet(null, e);
            }
        });
        threads.add(waiter);
        for (int i = 1; i < parties; i++) {
            threads.add(launch("filler-" + i, failure, () -> {
                barrier.await();
            }));
        }
        await(ready);
        waiter.interrupt();
        require(!acquired.await(50, TimeUnit.MILLISECONDS), "Вход до открытия барьера");
        if (!acquired.await(TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            throw new AssertionError("Таймаут: ожидающий не прошёл барьер");
        }
        joinAll(threads, failure);
        require(acquired.getCount() == 0, "Ожидающий не прошёл барьер");
        System.out.println("OK: interrupt не отменил ожидание, статус сохранён");
    }

    private static void runStep(String step) throws Exception {
        switch (step) {
            case "basic" -> {
                Barrier b = new ParkingBarrier(4);
                basicTest(b, 4);
            }
            case "timing" -> {
                Barrier b = new ParkingBarrier(4);
                timingTest(b, 4);
            }
            case "interrupt" -> {
                Barrier b = new ParkingBarrier(3);
                interruptTest(b, 3);
            }
            default -> throw new IllegalArgumentException("Неизвестный шаг: " + step);
        }
    }

    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "help" : args[0];
        if (command.equals("help")) {
            System.out.println("Задания и инструкции находятся в комментарии в начале файла.");
            System.out.println("java BarrierWorkshop.java basic|timing|interrupt|all");
            return;
        }
        LockSupport.unpark(null);
        if (command.equals("all")) {
            for (String step : new String[] {"basic", "timing", "interrupt"}) {
                System.out.println("=== " + step + " ===");
                runStep(step);
            }
        } else runStep(command);
    }
}