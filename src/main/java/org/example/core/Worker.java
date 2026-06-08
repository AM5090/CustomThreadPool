package org.example.core;

import org.example.logging.PoolLogger;
import org.example.queue.TaskQueue;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

public class Worker implements Runnable {

  private volatile boolean busy = false;
  private final int queueId;

  private final TaskQueue myQueue;
  private final CustomThreadPoolExecutor executor;
  private final long keepAliveTime;
  private final TimeUnit timeUnit;
  private final Thread thread;
  private volatile boolean running = true;

  public Worker(TaskQueue myQueue,
                CustomThreadPoolExecutor executor,
                long keepAliveTime,
                TimeUnit timeUnit,
                ThreadFactory threadFactory) {
    this.queueId = myQueue.getId();
    this.myQueue = myQueue;
    this.executor = executor;
    this.keepAliveTime = keepAliveTime;
    this.timeUnit = timeUnit;
    this.thread = threadFactory.newThread(this);
  }

  public void start() {
    thread.start();
  }

  public void interrupt() {
    thread.interrupt();
  }

  public void join() throws InterruptedException {
    thread.join();
  }

  public boolean isAlive() {
    return thread.isAlive();
  }

  public String getName() {
    return thread.getName();
  }

  public void stop() {
    running = false;
    thread.interrupt();
  }

  public int getQueueId() {
    return myQueue.getId();
  }

  public boolean isBusy() {
    return busy;
  }

  @Override
  public void run() {
    PoolLogger.log("[Worker] " + thread.getName() + " started");

    while (running && !Thread.currentThread().isInterrupted()) {
      try {
        Runnable task = myQueue.poll(keepAliveTime, timeUnit);

        if (task == null) {
          if (executor.getPoolSize() > executor.getCorePoolSize()) {
            PoolLogger.log("[Worker] " + thread.getName() + " idle timeout, stopping");
            break;
          }
          continue;
        }

        PoolLogger.log("[Worker] " + thread.getName() + " executes " + task.toString());
        busy = true;
        task.run();
        busy = false;

      } catch (InterruptedException e) {
        PoolLogger.log("[Worker] " + thread.getName() + " interrupted");
        break;
      } catch (Exception e) {
        PoolLogger.log("[Worker] " + thread.getName() + " error: " + e.getMessage());
      }
    }

    PoolLogger.log("[Worker] " + thread.getName() + " terminated");
    executor.removeWorker(this);
  }
}