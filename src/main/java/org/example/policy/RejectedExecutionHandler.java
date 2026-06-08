package org.example.policy;

import org.example.core.CustomThreadPoolExecutor;

public interface RejectedExecutionHandler {
  void reject(Runnable task, CustomThreadPoolExecutor executor);
}