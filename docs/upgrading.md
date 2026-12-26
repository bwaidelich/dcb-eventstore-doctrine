# Upgrading

## Upgrading to 8.0

This version requires version 6 of `wwwision/dcb-eventstore`. The database schema is unchanged.

- **Return value:** `append()` returns the `SequencePosition` of the last appended event instead of `void`. Code that ignores the return value works without a change. Classes that implement or decorate `EventStore` have to return the position as well.
- **Head:** `head()` is part of the `EventStore` interface now, so it can be used without depending on `DoctrineEventStore`. Its behavior is unchanged. Classes that implement or decorate `EventStore` have to add it.
- **Empty appends:** `append()` throws an `InvalidArgumentException` if no events are passed. Previously, this resulted in a `RuntimeException` because of invalid SQL.

## Upgrading to 7.0

### PostgreSQL

Previous versions did not serialize appends on PostgreSQL:

- **Deployment:** stop all processes running a previous version before the new version starts appending. While both run, subscribers can miss events and append conditions can be violated.
- **Past events:** subscribers might have skipped events already, and this can't be detected or repaired automatically. If that is a concern, rebuild their projections.
- **Throughput:** appends no longer run in parallel, see [Event ordering](advanced.md#event-ordering).
- **Lock timeout:** an append that doesn't get the lock within 30 seconds fails with a `RuntimeException`.
- **Other writers:** anything else that writes to the event table has to take the same lock, see [Event ordering](advanced.md#event-ordering).

### All platforms

- **Exceptions:** `read()`, `head()` and the iteration over read events throw a `RuntimeException` instead of DBAL exceptions. Code that catches a specific DBAL exception has to inspect `getPrevious()` instead, see [Exceptions](advanced.md#exceptions).
- **Internal API:** `connection`, `platform`, `createUniqueParameterName()`, `resetUniqueParameterCount()`, `isPostgreSQL()`, `isSQLite()` and `isMySQL()` of `DoctrineEventStoreConfiguration` are now `@internal`. They still work, but can change without a major version.
- **Index names:** index names now contain a hash of the table name. Existing tables work without a change. Running `setup()` once renames their indexes, and the GIN index on PostgreSQL isn't rebuilt.
