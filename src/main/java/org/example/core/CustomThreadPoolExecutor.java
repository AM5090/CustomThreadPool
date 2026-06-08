package org.example.core;

import org.example.factory.CustomThreadFactory;
import org.example.logging.PoolLogger;
import org.example.policy.RejectedExecutionHandler;
import org.example.policy.AbortPolicy;
import org.example.queue.QueueManager;
import org.example.queue.TaskQueue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.CopyOnWriteArrayList;

public class CustomThreadPoolExecutor implements CustomExecutor {

  private final QueueManager queueManager;
  private final TaskDispatcher dispatcher;
  private final ThreadFactory threadFactory;
  private final RejectedExecutionHandler rejectionHandler;
  private List<Worker> workers = new CopyOnWriteArrayList<>();

  private final int corePoolSize;
  private final int maxPoolSize;
  private final long keepAliveTime;
  private final TimeUnit timeUnit;
  private final int queueSize;
  private final int minSpareThreads;

  private volatile boolean isShutdown = false;
  private volatile boolean isTerminated = false;

  public CustomThreadPoolExecutor() {
    this.corePoolSize = 3;
    this.maxPoolSize = 9;
    this.keepAliveTime = 15;
    this.timeUnit = TimeUnit.SECONDS;
    this.queueSize = 10;
    this.minSpareThreads = 2;
    this.rejectionHandler = new AbortPolicy();

    this.threadFactory = new CustomThreadFactory();
    this.queueManager = new QueueManager(maxPoolSize, queueSize);
    this.dispatcher = new TaskDispatcher(queueManager);

    this.workers = new CopyOnWriteArrayList<>();
    this.isShutdown = false;
    this.isTerminated = false;

    for (int i = 0; i < corePoolSize; i++) {
      addWorker(i);
    }

    PoolLogger.log("[Pool] CustomThreadPoolExecutor initialized with corePoolSize=" + corePoolSize
            + ", maxPoolSize=" + maxPoolSize + ", queueSize=" + queueSize
            + ", minSpareThreads=" + minSpareThreads);
  }

  public CustomThreadPoolExecutor(
          int corePoolSize,
          int maxPoolSize,
          long keepAliveTime,
          TimeUnit timeUnit,
          int queueSize,
          int minSpareThreads,
          RejectedExecutionHandler rejectionHandler
  ) {
    this.corePoolSize = corePoolSize;
    this.maxPoolSize = maxPoolSize;
    this.keepAliveTime = keepAliveTime;
    this.timeUnit = timeUnit;
    this.queueSize = queueSize;
    this.minSpareThreads = minSpareThreads;
    this.rejectionHandler = rejectionHandler;

    this.threadFactory = new CustomThreadFactory();
    this.queueManager = new QueueManager(maxPoolSize, queueSize);
    this.dispatcher = new TaskDispatcher(queueManager);

    for (int i = 0; i < corePoolSize; i++) {
      addWorker(i);
    }

    PoolLogger.log("[Pool] CustomThreadPoolExecutor initialized with corePoolSize=" + corePoolSize
            + ", maxPoolSize=" + maxPoolSize + ", queueSize=" + queueSize
            + ", minSpareThreads=" + minSpareThreads);
  }

  private void addWorker(int queueIndex) {
    if (workers.size() >= maxPoolSize) {
      return;
    }

    TaskQueue queue = queueManager.getQueue(queueIndex);
    Worker worker = new Worker(queue, this, keepAliveTime, timeUnit, threadFactory);
    workers.add(worker);
    worker.start();

    PoolLogger.log("[Pool] Added new worker for queue " + queueIndex + ", total workers: " + workers.size());
  }

  private int findFreeQueueIndex() {
    for (int i = 0; i < queueManager.getAllQueues().size(); i++) {
      final int queueIndex = i;
      boolean hasWorker = workers.stream().anyMatch(w -> w.getQueueId() == queueIndex);
      if (!hasWorker) {
        return queueIndex;
      }
    }
    return -1;
  }

  private void checkMinSpareThreads() {
    if (isShutdown) return;

    long freeThreadsCount = workers.stream().filter(w -> !w.isBusy()).count();

    if (freeThreadsCount < minSpareThreads && workers.size() < maxPoolSize) {
      int freeQueueIndex = findFreeQueueIndex();
      if (freeQueueIndex != -1) {
        PoolLogger.log("[Pool] Free threads (" + freeThreadsCount + ") < minSpareThreads ("
                + minSpareThreads + "), creating new worker");
        addWorker(freeQueueIndex);
      }
    }
  }

  @Override
  public void execute(Runnable command) {
    if (isShutdown) {
      PoolLogger.log("[Pool] Task rejected: pool is shutdown");
      rejectionHandler.reject(command, this);
      return;
    }

    TaskQueue targetQueue = dispatcher.dispatch(command);

    boolean accepted = targetQueue.offer(command);

    if (accepted) {
      PoolLogger.log("[Pool] Task accepted into queue " + targetQueue.getId() + ": " + command.toString());
      checkMinSpareThreads();
      return;
    }

    PoolLogger.log("[Pool] Queue " + targetQueue.getId() + " is full, trying to add new worker");

    if (workers.size() < maxPoolSize) {
      int freeQueueIndex = findFreeQueueIndex();
      if (freeQueueIndex != -1) {
        addWorker(freeQueueIndex);
        // Повторяем попытку для той же задачи
        TaskQueue newQueue = queueManager.getQueue(freeQueueIndex);
        boolean retryAccepted = newQueue.offer(command);
        if (retryAccepted) {
          PoolLogger.log("[Pool] Task accepted into new queue " + freeQueueIndex);
          checkMinSpareThreads();
          return;
        }
      }
    }

    PoolLogger.log("[Pool] All queues full and maxPoolSize reached, task rejected");
    rejectionHandler.reject(command, this);
  }

  @Override
  public <T> Future<T> submit(Callable<T> callable) {
    FutureTask<T> future = new FutureTask<>(callable);
    execute(future);
    return future;
  }

  @Override
  public void shutdown() {
    PoolLogger.log("[Pool] Shutdown initiated");
    isShutdown = true;

    for (Worker w : workers) {
      w.interrupt();
    }

    for (Worker w : workers) {
      try {
        w.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    isTerminated = true;
    PoolLogger.log("[Pool] Shutdown complete");
  }

  @Override
  public List<Runnable> shutdownNow() {
    PoolLogger.log("[Pool] ShutdownNow initiated");
    isShutdown = true;

    List<Runnable> remainingTasks = new ArrayList<>();
    for (TaskQueue queue : queueManager.getAllQueues()) {
      queue.drainTo(remainingTasks);
    }

    for (Worker w : workers) {
      w.interrupt();
    }

    for (Worker w : workers) {
      try {
        w.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    isTerminated = true;
    PoolLogger.log("[Pool] ShutdownNow complete, " + remainingTasks.size() + " tasks remaining");

    return remainingTasks;
  }

  public int getPoolSize() {
    return workers.size();
  }

  public int getCorePoolSize() {
    return corePoolSize;
  }

  public int getMaxPoolSize() {
    return maxPoolSize;
  }

  public boolean isShutdown() {
    return isShutdown;
  }

  public boolean isTerminated() {
    return isTerminated;
  }

  public void removeWorker(Worker worker) {
    workers.remove(worker);
    PoolLogger.log("[Pool] Worker " + worker.getName() + " removed, remaining workers: " + workers.size());
  }
}

