package org.example.queue;

import java.util.ArrayList;
import java.util.List;

public class QueueManager {
  private final ArrayList<TaskQueue> allTaskQueues = new ArrayList<>();

  public QueueManager(Integer queuesCount, Integer everyQueueSize) {
    for (int i = 0; i < queuesCount; i++) {
      TaskQueue newTaskQueue = new TaskQueue(i, everyQueueSize);
      this.allTaskQueues.add(newTaskQueue);
    }
  }

  public TaskQueue getQueue(int index) {
    return this.allTaskQueues.get(index);
  }

  public List<TaskQueue> getAllQueues() {
    return this.allTaskQueues;
  }
}
