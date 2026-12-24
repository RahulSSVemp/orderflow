package dev.orderflow.testsupport;

import org.testcontainers.containers.GenericContainer;

/** Separate from Infrastructure, so only the tests that need Redis start it. */
public final class RedisInfrastructure {

    public static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:8.12.2-alpine").withExposedPorts(6379);

    static {
        REDIS.start();
    }

    private RedisInfrastructure() {
    }
}
