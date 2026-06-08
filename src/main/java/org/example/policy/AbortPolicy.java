package org.example.policy;

import org.example.core.CustomThreadPoolExecutor;
import java.util.concurrent.RejectedExecutionException;

public class AbortPolicy implements RejectedExecutionHandler {
  @Override
  public void reject(Runnable task, CustomThreadPoolExecutor executor) {
    throw new RejectedExecutionException("Task " + task + " rejected from " + executor);
  }
}