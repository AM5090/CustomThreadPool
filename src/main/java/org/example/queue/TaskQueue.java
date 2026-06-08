package org.example.queue;

import java.util.Collection;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

public class TaskQueue {
  private final BlockingQueue<Runnable> queue;
  private final int id;

  public TaskQueue(int id, int capacity) {
    this.id = id;
    this.queue = new ArrayBlockingQueue<>(capacity);
  }

  public boolean offer(Runnable task) {
    return queue.offer(task);
  }

  public Runnable poll(long timeout, TimeUnit unit) throws InterruptedException {
    return queue.poll(timeout, unit);
  }

  public int size() {
    return queue.size();
  }

  public int getId() {
    return id;
  }

  public void drainTo(Collection<? super Runnable> collection) {
    queue.drainTo(collection);
  }
}
