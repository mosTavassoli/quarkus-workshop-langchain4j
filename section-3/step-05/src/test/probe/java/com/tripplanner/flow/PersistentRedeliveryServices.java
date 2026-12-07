package com.tripplanner.flow;

import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Files;

/** Owns both disposable services outside the lifecycle of the two app boots. */
public class PersistentRedeliveryServices implements LauncherSessionListener {
    static final String JDBC_URL = "probe.redelivery.jdbc";
    static final String DATABASE_ID = "probe.redelivery.db-id";
    // Digest of the official postgres:18 image.
    static final String DB_IMAGE = "postgres@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328";
    static final String DB_USER = "probe";
    static final String DB_PASSWORD = "probe-local-only";

    private final RedeliveryBroker kafka = new RedeliveryBroker();
    private PostgreSQLContainer postgres;

    @Override
    public void launcherSessionOpened(LauncherSession session) {
        if (!Boolean.getBoolean("probe.redelivery")) {
            return;
        }
        try {
            Files.deleteIfExists(PersistentRedeliveryTrial.REPORT);
            kafka.launcherSessionOpened(session);
            postgres = new PostgreSQLContainer(DB_IMAGE)
                    .withDatabaseName("redelivery").withUsername(DB_USER).withPassword(DB_PASSWORD);
            postgres.start();
            System.setProperty(JDBC_URL, postgres.getJdbcUrl());
            System.setProperty(DATABASE_ID, postgres.getContainerId());
        } catch (Exception e) {
            launcherSessionClosed(session);
            throw new IllegalStateException("Could not start disposable Kafka and PostgreSQL", e);
        }
    }

    @Override
    public void launcherSessionClosed(LauncherSession session) {
        try {
            if (postgres != null) {
                System.clearProperty(JDBC_URL);
                System.clearProperty(DATABASE_ID);
                postgres.stop();
                postgres = null;
            }
        } finally {
            kafka.launcherSessionClosed(session);
        }
    }
}
