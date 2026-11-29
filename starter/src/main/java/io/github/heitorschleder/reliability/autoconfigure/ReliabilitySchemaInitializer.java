package io.github.heitorschleder.reliability.autoconfigure;

import java.util.List;
import javax.sql.DataSource;
import org.springframework.boot.jdbc.init.DataSourceScriptDatabaseInitializer;
import org.springframework.boot.sql.init.DatabaseInitializationMode;
import org.springframework.boot.sql.init.DatabaseInitializationSettings;

/** Runs the starter's schema script when {@code reliability.jdbc.initialize-schema} asks for it. */
public class ReliabilitySchemaInitializer extends DataSourceScriptDatabaseInitializer {

    static final String SCHEMA = "classpath:io/github/heitorschleder/reliability/schema-postgresql.sql";

    public ReliabilitySchemaInitializer(DataSource dataSource, DatabaseInitializationMode mode) {
        super(dataSource, settings(mode));
    }

    private static DatabaseInitializationSettings settings(DatabaseInitializationMode mode) {
        DatabaseInitializationSettings settings = new DatabaseInitializationSettings();
        settings.setSchemaLocations(List.of(SCHEMA));
        settings.setMode(mode);
        return settings;
    }
}
