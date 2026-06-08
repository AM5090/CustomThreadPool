package org.example.factory;

import org.example.logging.PoolLogger;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ThreadFactory;

public class CustomThreadFactory implements ThreadFactory {

  private final AtomicInteger counter = new AtomicInteger(1);

  @Override
  public Thread newThread(Runnable r) {
    String namePrefix = "CustomThread - ";
    String threadName = namePrefix + counter.getAndIncrement();
    Thread thread = new Thread(r, threadName);

    PoolLogger.log("[ThreadFactory] Creating new thread: " + thread.getName());

    thread.setUncaughtExceptionHandler((t, e) ->
      PoolLogger.log("[ThreadFactory] Thread " + t.getName() + " died unexpectedly: " + e.getMessage())
    );

    return thread;
  }
}