# 0002 — The application owns the schema

- Status: proposed
- Date: 2026-11-29

## Context and problem

The starter needs three tables. A library can create them itself (a Flyway migration on the classpath, or a
script run at startup), or leave that to the application.

## Considered options

- **Flyway migration on the library's classpath.** It collides with the application's own version numbers and
  `flyway.locations`.
- **Startup script, always on.** Surprising in production, where schema changes go through review.
- **Ship the SQL and let the application decide.** This is what Spring Batch and Spring Session do.

## Decision

The script ships as `io/github/heitorschleder/reliability/schema-postgresql.sql` and uses `IF NOT EXISTS`
everywhere. `reliability.jdbc.initialize-schema` (default `never`) can run it at startup through Spring Boot's
`DataSourceScriptDatabaseInitializer`. The README and the sample recommend copying the script into the
application's migrations.

## Consequences

- Production schema changes stay in the application's migration history.
- Future versions of the starter that change the schema must document the migration step.
- `response_body` and `payload` are `TEXT`, not `JSONB`. JSONB reorders keys and strips whitespace, and a replayed
  response must be byte-identical to the first one.
