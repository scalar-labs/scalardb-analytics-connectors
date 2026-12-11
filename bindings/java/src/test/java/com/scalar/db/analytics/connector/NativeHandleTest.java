package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** The guard between calls on a handle and its close, without native code. */
class NativeHandleTest {
  private static final long POINTER = 0x1234;

  @Test
  void aCloseWaitsForTheCallRunningOnTheHandle() throws Exception {
    AtomicLong closed = new AtomicLong();
    NativeHandle handle = new NativeHandle("data source", POINTER, closed::set);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      Future<Long> call =
          threads.submit(
              () ->
                  handle.call(
                      pointer -> {
                        entered.countDown();
                        await(release);
                        // The handle is still open while the call runs.
                        assertEquals(0, closed.get());
                        return pointer;
                      }));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      AtomicReference<Thread> closer = new AtomicReference<>();
      Future<?> close =
          threads.submit(
              () -> {
                closer.set(Thread.currentThread());
                handle.close();
              });

      // Wait until the close blocks on the guard, or returns if the guard is broken.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!close.isDone()
          && (closer.get() == null || closer.get().getState() != Thread.State.WAITING)) {
        assertTrue(System.nanoTime() < deadline, "the close neither blocked nor returned");
        Thread.onSpinWait();
      }
      assertFalse(close.isDone());
      assertEquals(0, closed.get());

      release.countDown();
      assertEquals(POINTER, call.get(10, TimeUnit.SECONDS));
      close.get(10, TimeUnit.SECONDS);
      assertEquals(POINTER, closed.get());
      assertTrue(handle.isClosed());
    } finally {
      threads.shutdownNow();
    }
  }

  @Test
  void callsAfterTheCloseThrowWithoutReachingTheHandle() {
    NativeHandle handle = new NativeHandle("session", POINTER, pointer -> {});
    handle.close();
    AtomicInteger calls = new AtomicInteger();
    IllegalStateException error =
        assertThrows(IllegalStateException.class, () -> handle.call(pointer -> calls.incrementAndGet()));
    assertEquals("the session is closed", error.getMessage());
    assertEquals(0, calls.get());
  }

  @Test
  void concurrentClosesCloseTheHandleOnce() throws Exception {
    AtomicInteger closes = new AtomicInteger();
    NativeHandle handle = new NativeHandle("data source", POINTER, pointer -> closes.incrementAndGet());
    int threadCount = 8;
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService threads = Executors.newFixedThreadPool(threadCount);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < threadCount; i++) {
        futures.add(
            threads.submit(
                () -> {
                  await(start);
                  handle.close();
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(10, TimeUnit.SECONDS);
      }
    } finally {
      threads.shutdownNow();
    }
    assertEquals(1, closes.get());
    handle.close();
    assertEquals(1, closes.get());
  }

  @Test
  void callsOnAHandleRunConcurrently() throws Exception {
    NativeHandle handle = new NativeHandle("data source", POINTER, pointer -> {});
    // Both calls must be inside at once for either to return.
    CountDownLatch inside = new CountDownLatch(2);
    ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      List<Future<Boolean>> calls = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        calls.add(
            threads.submit(
                () ->
                    handle.call(
                        pointer -> {
                          inside.countDown();
                          try {
                            return inside.await(10, TimeUnit.SECONDS);
                          } catch (InterruptedException e) {
                            throw new AssertionError(e);
                          }
                        })));
      }
      for (Future<Boolean> call : calls) {
        assertTrue(call.get(20, TimeUnit.SECONDS));
      }
    } finally {
      threads.shutdownNow();
    }
  }

  @Test
  void aCloseFromInsideACallIsRefusedInsteadOfWaitingForItself() {
    AtomicInteger closes = new AtomicInteger();
    NativeHandle handle = new NativeHandle("session", POINTER, pointer -> closes.incrementAndGet());
    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                handle.call(
                    pointer -> {
                      handle.close();
                      return null;
                    }));
    assertEquals("the session is closed from inside a call on it", error.getMessage());
    assertFalse(handle.isClosed());
    handle.close();
    assertEquals(1, closes.get());
  }

  @Test
  void aNullHandleIsRefused() {
    assertThrows(IllegalArgumentException.class, () -> new NativeHandle("session", 0, p -> {}));
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void aHandleWhoseObjectCannotBeMadeIsClosed() {
    AtomicLong closed = new AtomicLong();
    IllegalStateException failure = new IllegalStateException("no object");
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                NativeHandle.adopt(
                    POINTER,
                    pointer -> {
                      throw failure;
                    },
                    closed::set));
    assertSame(failure, thrown);
    assertEquals(POINTER, closed.get());

    closed.set(0);
    assertEquals(
        Long.valueOf(POINTER), NativeHandle.adopt(POINTER, Long::valueOf, closed::set));
    assertEquals(0, closed.get());
  }
}
