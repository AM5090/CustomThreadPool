package org.example.logging;

import java.time.Instant;

public class PoolLogger {

  public static void log(String message) {
    System.out.println("[" + Instant.now() + "] " + message);
  }

  public static void log(String level, String message) {
    System.out.println("[" + Instant.now() + "] [" + level + "] " + message);
  }
}