package org.example.policy;

import org.example.core.CustomThreadPoolExecutor;
import org.example.logging.PoolLogger;

public class CallerRunsPolicy implements RejectedExecutionHandler {

  @Override
  public void reject(Runnable task, CustomThreadPoolExecutor executor) {
    PoolLogger.log("WARNING", "[CallerRunsPolicy] Queue full, executing task in caller thread: " + Thread.currentThread().getName());
    task.run();
  }
}