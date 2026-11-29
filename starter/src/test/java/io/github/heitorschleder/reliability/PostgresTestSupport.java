package io.github.heitorschleder.reliability;

import javax.sql.DataSource;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SimpleDriverDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.core.io.ClassPathResource;
import org.testcontainers.containers.PostgreSQLContainer;

/** One Postgres container for the whole test run; each test class gets its own database. */
public final class PostgresTestSupport {

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static {
        POSTGRES.start();
    }

    private PostgresTestSupport() {}

    /** Creates an empty database and returns its JDBC URL. */
    public static String freshDatabaseUrl() {
        String name = "db_" + Long.toHexString(System.nanoTime());
        new JdbcTemplate(dataSource(POSTGRES.getJdbcUrl())).execute("CREATE DATABASE " + name);
        return POSTGRES.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + name + "$1");
    }

    public static String username() {
        return POSTGRES.getUsername();
    }

    public static String password() {
        return POSTGRES.getPassword();
    }

    /** A non-pooled DataSource: every borrow opens a new connection, every release closes it. */
    public static DataSource dataSource(String url) {
        // Not pooled: tests create many databases, and pools that are never closed would exhaust Postgres.
        return DataSourceBuilder.create().type(SimpleDriverDataSource.class)
                .url(url).username(username()).password(password()).build();
    }

    /** A fresh database with the starter's schema applied. */
    public static DataSource freshDatabaseWithSchema() {
        DataSource dataSource = dataSource(freshDatabaseUrl());
        new ResourceDatabasePopulator(new ClassPathResource("io/github/heitorschleder/reliability/schema-postgresql.sql"))
                .execute(dataSource);
        return dataSource;
    }

    /** Spring properties pointing a context at {@code url}. */
    public static String[] properties(String url) {
        return new String[] {
            "spring.datasource.url=" + url,
            "spring.datasource.username=" + username(),
            "spring.datasource.password=" + password()
        };
    }
}
