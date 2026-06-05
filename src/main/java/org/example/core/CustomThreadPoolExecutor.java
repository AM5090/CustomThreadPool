package org.example.core;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class CustomThreadPoolExecutor implements CustomExecutor {

  private final Integer corePoolSize; // минимальное количество потоков
  private final Integer maxPoolSize; // максимальное количество потоков
  private final Integer keepAliveTime; // время простоя потока
  private final TimeUnit timeUnit; // единицы измерения времени простоя потока
  private final Integer queueSize; // количество задач в очереди
  private final Integer minSpareThreads; // минимальное число резервных потоков

  public CustomThreadPoolExecutor() {
    this.corePoolSize = 3;
    this.maxPoolSize = 9;
    this.keepAliveTime = 15;
    this.timeUnit = TimeUnit.SECONDS;
    this.queueSize = 10;
    this.minSpareThreads = 2;
  }

  public CustomThreadPoolExecutor(
    Integer corePoolSize,
    Integer maxPoolSize,
    Integer keepAliveTime,
    TimeUnit timeUnit,
    Integer queueSize,
    Integer minSpareThreads
  ) {
    this.corePoolSize = corePoolSize;
    this.maxPoolSize = maxPoolSize;
    this.keepAliveTime = keepAliveTime;
    this.timeUnit = timeUnit;
    this.queueSize = queueSize;
    this.minSpareThreads = minSpareThreads;
  }

  @Override
  public void execute(Runnable command) {

  }

  @Override
  public <T> Future<T> submit(Callable<T> callable) {
    return null;
  }

  @Override
  public void shutdown() {

  }

  @Override
  public void shutdownNow() {

  }
}
