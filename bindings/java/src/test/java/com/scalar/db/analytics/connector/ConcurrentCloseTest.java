package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Closes racing calls on the same handle through the C API, in a JVM of its own. A close freeing a
 * handle a call still uses would crash the JVM or corrupt memory, so the test passes only if every
 * race ends in a result or a Java exception.
 */
class ConcurrentCloseTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  private static final int THREADS = 8;
  private static final int ROUNDS = 50;

  private static ExecutorService threads;

  @BeforeAll
  static void initialize() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    threads = Executors.newFixedThreadPool(THREADS);
  }

  @AfterAll
  static void stop() {
    threads.shutdownNow();
  }

  @Test
  void aDataSourceClosedWhileSessionsOpenOnItEndsEveryCallCleanly() throws Exception {
    for (int round = 0; round < ROUNDS; round++) {
      DataSource dataSource =
          LIBRARY.openDataSource("test", Map.of("label", "java-race-" + round));
      // Counted down once each thread has opened a session, so that the close
      // races threads in the middle of their loops.
      CountDownLatch running = new CountDownLatch(THREADS);
      List<Future<Integer>> openers = new ArrayList<>();
      for (int i = 0; i < THREADS; i++) {
        openers.add(
            threads.submit(
                () -> {
                  int opened = 0;
                  while (true) {
                    Session session;
                    try {
                      session = dataSource.openSession();
                    } catch (IllegalStateException e) {
                      assertEquals("the data source is closed", e.getMessage());
                      return opened;
                    }
                    if (opened++ == 0) {
                      running.countDown();
                    }
                    session.close();
                  }
                }));
      }
      assertTrue(running.await(10, TimeUnit.SECONDS));
      dataSource.close();
      for (Future<Integer> opener : openers) {
        assertTrue(opener.get(30, TimeUnit.SECONDS) > 0);
      }
    }
  }

  @Test
  void concurrentClosesOfOneHandleCloseItOnce() throws Exception {
    for (int round = 0; round < ROUNDS; round++) {
      DataSource dataSource =
          LIBRARY.openDataSource("test", Map.of("label", "java-closes-" + round));
      Session session = dataSource.openSession();
      CountDownLatch start = new CountDownLatch(1);
      List<Future<?>> closes = new ArrayList<>();
      for (int i = 0; i < THREADS; i++) {
        // Half close the session and half the Data Source, in no fixed order.
        AutoCloseable target = i % 2 == 0 ? session : dataSource;
        closes.add(
            threads.submit(
                () -> {
                  start.await();
                  target.close();
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> close : closes) {
        close.get(30, TimeUnit.SECONDS);
      }
    }
  }
}
