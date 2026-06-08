package org.example;

import org.example.core.CustomThreadPoolExecutor;
import org.example.policy.CallerRunsPolicy;
import org.example.policy.DiscardPolicy;

import java.util.concurrent.TimeUnit;

public class Main {
    public static void main(String[] args) throws InterruptedException {

        CustomThreadPoolExecutor pool = new CustomThreadPoolExecutor(
                2,
                4,
                5,
                TimeUnit.SECONDS,
                5,
                2,
                new CallerRunsPolicy()
//                new DiscardPolicy()
        );

        for (int i = 1; i <= 20; i++) {
            final int taskId = i;
            pool.execute(() -> {
                System.out.println("Task " + taskId + " STARTED in thread " + Thread.currentThread().getName());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                System.out.println("Task " + taskId + " FINISHED");
            });

            Thread.sleep(50);
        }

        Thread.sleep(8000);

        pool.shutdown();

        System.out.println("All tasks submitted, pool shutdown complete");
    }
}