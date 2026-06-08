package org.example.core;

import org.example.queue.QueueManager;
import org.example.queue.TaskQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class TaskDispatcher {

  private final QueueManager queueManager;
  private final AtomicInteger counter = new AtomicInteger(0);

  public TaskDispatcher(QueueManager queueManager) {
    this.queueManager = queueManager;
  }

  public TaskQueue dispatch(Runnable task) {
    int queueCount = queueManager.getAllQueues().size();
    int index = counter.getAndIncrement() % queueCount;
    return queueManager.getQueue(index);
  }
}