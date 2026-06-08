package org.example.policy;

import org.example.core.CustomThreadPoolExecutor;
import org.example.logging.PoolLogger;

public class DiscardPolicy implements RejectedExecutionHandler {

  @Override
  public void reject(Runnable task, CustomThreadPoolExecutor executor) {
    PoolLogger.log("WARNING", "[DiscardPolicy] Task discarded: " + task.toString());
  }
}