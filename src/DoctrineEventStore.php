<?php

declare(strict_types=1);

namespace Wwwision\DCBEventStoreDoctrine;

use DateTimeImmutable;
use Doctrine\DBAL\ArrayParameterType;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Exception as DbalException;
use Doctrine\DBAL\Exception\DeadlockException;
use Doctrine\DBAL\ParameterType;
use Doctrine\DBAL\Platforms\AbstractPlatform;
use Doctrine\DBAL\Query\QueryBuilder;
use Doctrine\DBAL\Schema\AbstractSchemaManager;
use Doctrine\DBAL\Schema\Schema;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\Type;
use Doctrine\DBAL\Types\Types;
use InvalidArgumentException;
use JsonException;
use RuntimeException;
use Webmozart\Assert\Assert;
use Wwwision\DCBEventStore\AppendCondition\AppendCondition;
use Wwwision\DCBEventStore\Event\Event;
use Wwwision\DCBEventStore\Event\Events;
use Wwwision\DCBEventStore\Event\EventType;
use Wwwision\DCBEventStore\EventStore;
use Wwwision\DCBEventStore\Exceptions\ConditionalAppendFailed;
use Wwwision\DCBEventStore\Query\Query;
use Wwwision\DCBEventStore\Query\QueryItem;
use Wwwision\DCBEventStore\ReadOptions;
use Wwwision\DCBEventStore\SequencedEvent\SequencedEvent;
use Wwwision\DCBEventStore\SequencedEvent\SequencedEvents;
use Wwwision\DCBEventStore\SequencedEvent\SequencePosition;

use function count;
use function hash;
use function implode;
use function iterator_to_array;
use function json_encode;
use function preg_match;
use function sprintf;
use function str_contains;
use function strrpos;
use function substr;

use const JSON_THROW_ON_ERROR;

final class DoctrineEventStore implements EventStore
{
    private const FORMER_TAGS_INDEX_NAME = 'tags';

    public function __construct(
        private readonly DoctrineEventStoreConfiguration $config,
    ) {}

    public static function create(Connection $connection, string $eventTableName): self
    {
        $config = DoctrineEventStoreConfiguration::create($connection, $eventTableName);
        return new self($config);
    }

    public function setup(): void
    {
        try {
            foreach ($this->determineRequiredSqlStatements() as $statement) {
                $this->config->connection->executeStatement($statement);
            }
            if ($this->config->isPostgreSQL()) {
                $this->config->connection->executeStatement('CREATE INDEX IF NOT EXISTS ' . $this->indexName('tags') . ' ON ' . $this->config->eventTableName . ' USING gin (tags jsonb_path_ops)');
            }
        } catch (DbalException $e) {
            throw new RuntimeException(sprintf('Failed to setup event store: %s', $e->getMessage()), 1687010035, $e);
        }
    }

    /**
     * @return array<string>
     * @throws DbalException
     */
    private function determineRequiredSqlStatements(): array
    {
        $schemaManager = $this->config->connection->createSchemaManager();
        $platform = $this->config->connection->getDatabasePlatform();
        if (!$schemaManager->tablesExist([$this->config->eventTableName])) {
            return $platform->getCreateTableSQL($this->databaseSchema($schemaManager)->getTable($this->config->eventTableName));
        }
        $tableSchema = $schemaManager->introspectTable($this->config->eventTableName);
        $tagsIndexStatements = $this->config->isPostgreSQL() ? $this->removeTagsIndexFromComparison($tableSchema) : [];
        $fromSchema = new Schema([$tableSchema], [], $schemaManager->createSchemaConfig());
        $schemaDiff = $schemaManager->createComparator()->compareSchemas($fromSchema, $this->databaseSchema($schemaManager));
        return [...$tagsIndexStatements, ...$platform->getAlterSchemaSQL($schemaDiff)];
    }

    /**
     * The GIN index on tags can't be expressed in the DBAL schema, so the comparator would drop it.
     * Removing it from the comparison prevents setup() from rebuilding it, which can take long and blocks appends.
     *
     * @return list<string> statements that are required to keep the index
     */
    private function removeTagsIndexFromComparison(Table $tableSchema): array
    {
        $indexName = $this->indexName('tags');
        if ($tableSchema->hasIndex($indexName)) {
            $tableSchema->dropIndex($indexName);
            return [];
        }
        if (!$tableSchema->hasIndex(self::FORMER_TAGS_INDEX_NAME)) {
            return [];
        }
        $tableSchema->dropIndex(self::FORMER_TAGS_INDEX_NAME);
        $schemaSeparatorPosition = strrpos($this->config->eventTableName, '.');
        $schemaPrefix = $schemaSeparatorPosition === false ? '' : substr($this->config->eventTableName, 0, $schemaSeparatorPosition + 1);
        return ['ALTER INDEX ' . $schemaPrefix . self::FORMER_TAGS_INDEX_NAME . ' RENAME TO ' . $indexName];
    }

    /**
     * @param AbstractSchemaManager<AbstractPlatform> $schemaManager
     * @throws DbalException
     */
    private function databaseSchema(AbstractSchemaManager $schemaManager): Schema
    {
        $schemaConfiguration = $schemaManager->createSchemaConfig();
        $defaultTableOptions = $schemaConfiguration->getDefaultTableOptions();
        if (!isset($defaultTableOptions['charset']) && !$this->config->isSQLite()) {
            $defaultTableOptions['charset'] = 'utf8mb4';
            $schemaConfiguration->setDefaultTableOptions($defaultTableOptions);
        }
        $schema = new Schema(schemaConfig: $schemaConfiguration);

        $eventsTable = $schema->createTable($this->config->eventTableName);
        $eventsTable->addColumn('sequence_number', $this->config->isSQLite() ? Types::INTEGER : Types::BIGINT)
            ->setAutoincrement(true)
            ->setUnsigned(true);

        $eventsTable->addColumn('type', Types::STRING)
            ->setLength(EventType::LENGTH_MAX)
            ->setPlatformOptions($this->config->isSQLite() ? [] : ['charset' => 'ascii']);

        $eventsTable->addColumn('data', Types::TEXT);

        $eventsTable->addColumn('metadata', Types::JSON)
            ->setNotnull(false)
            ->setPlatformOptions($this->config->isPostgreSQL() ? ['jsonb' => true] : []);

        $eventsTable->addColumn('tags', Types::JSON)
            ->setPlatformOptions($this->config->isPostgreSQL() ? ['jsonb' => true] : []);

        $eventsTable->addColumn('recorded_at', Types::DATETIME_IMMUTABLE);
        $eventsTable->addIndex(['type'], $this->indexName('type'));
        $eventsTable->addIndex(['type', 'sequence_number'], $this->indexName('type_sequence_number'));
        $eventsTable->setPrimaryKey(['sequence_number']);

        return $schema;
    }

    /**
     * Index names are unique per schema on PostgreSQL and SQLite, so they have to differ between event tables.
     * The table name is hashed to stay within identifier length limits and to support schema-qualified table names.
     */
    private function indexName(string $suffix): string
    {
        return 'idx_' . hash('crc32b', $this->config->eventTableName) . '_' . $suffix;
    }

    /**
     * @throws RuntimeException if the database fails or returns invalid JSON, here or while iterating over the returned events
     */
    public function read(Query $query, ReadOptions|null $options = null): SequencedEvents
    {
        try {
            $queryBuilder = $this->createReadQueryBuilder($options);
            if (self::isSingleEventTypeQuery($query)) {
                $this->addDcbQueryWhereConstraints($queryBuilder, $query);
            } else {
                $backwards = $options->backwards ?? false;
                $positionCondition = $options?->from !== null ? 'sequence_number ' . ($backwards ? '<=' : '>=') . ' :minimumPosition' : null;
                $this->addDcbQueryConstraints($queryBuilder, $query, $positionCondition, $options?->limit, $backwards);
            }
            return self::fetchSequencedEvents($queryBuilder);
        } catch (DbalException|JsonException $e) {
            throw self::readFailed($e);
        }
    }

    /**
     * A query for one event type can walk the index on (type, sequence_number) in the requested order, so it doesn't need a derived table.
     * This doesn't apply to other queries: A database would walk the primary key instead if the filter is expected to match soon,
     * and scan the whole table if the matching events are clustered somewhere else in the log. See docs/decisions.md
     */
    private static function isSingleEventTypeQuery(Query $query): bool
    {
        $items = iterator_to_array($query, false);
        if (count($items) !== 1) {
            return false;
        }
        $item = $items[0];
        return $item->tags === null && !$item->onlyLastEvent && $item->eventTypes !== null && count($item->eventTypes->toStringArray()) === 1;
    }

    private function createReadQueryBuilder(ReadOptions|null $options): QueryBuilder
    {
        $backwards = $options->backwards ?? false;
        $queryBuilder = $this->config->connection->createQueryBuilder()
            ->select('events.*')
            ->from($this->config->eventTableName, 'events')
            ->orderBy('events.sequence_number', $backwards ? 'DESC' : 'ASC');
        if ($options !== null && $options->from !== null) {
            $operator = $backwards ? '<=' : '>=';
            $queryBuilder->andWhere('events.sequence_number ' . $operator . ' :minimumPosition')->setParameter('minimumPosition', $options->from->value);
        }
        if ($options !== null && $options->limit !== null) {
            $queryBuilder->setMaxResults($options->limit);
        }
        return $queryBuilder;
    }

    /**
     * @throws DbalException
     */
    private static function fetchSequencedEvents(QueryBuilder $queryBuilder): SequencedEvents
    {
        $result = $queryBuilder->executeQuery();
        return SequencedEvents::create(static function () use ($result) {
            try {
                while (($row = $result->fetchAssociative()) !== false) {
                    yield self::databaseRowToSequencedEvent($row);
                }
            } catch (DbalException|JsonException $e) {
                throw self::readFailed($e);
            }
        });
    }

    private static function readFailed(DbalException|JsonException $previous): RuntimeException
    {
        return new RuntimeException(sprintf('Failed to read events: %s', $previous->getMessage()), 1793840001, $previous);
    }

    /**
     * Returns the position of the last committed event, or NULL if the event store is empty
     *
     * NOTE: This must not read the counter of the sequence or AUTO_INCREMENT column: It is ahead of the committed
     * events while an append is in flight, so a worker would checkpoint past events it hasn't seen yet
     *
     * @throws RuntimeException if the database fails
     */
    public function head(): SequencePosition|null
    {
        try {
            $head = $this->config->connection->createQueryBuilder()
                ->select('MAX(sequence_number)')
                ->from($this->config->eventTableName)
                ->fetchOne();
        } catch (DbalException $e) {
            throw new RuntimeException(sprintf('Failed to determine the head: %s', $e->getMessage()), 1793840002, $e);
        }
        if ($head === null) {
            return null;
        }
        Assert::numeric($head);
        return SequencePosition::fromInteger((int) $head);
    }

    /**
     * Creates a waiter that lets an idle worker block until there might be new events
     *
     * @param Connection $dedicatedConnection Must not be used for anything else
     * @param float $pollIntervalSeconds The interval in which the head of the event store is checked
     */
    public function createWaiter(Connection $dedicatedConnection, float $pollIntervalSeconds = 1.0): EventStoreWaiter
    {
        return new PollingWaiter(DoctrineEventStoreConfiguration::create($dedicatedConnection, $this->config->eventTableName), $pollIntervalSeconds);
    }

    public function append(Events|Event $events, AppendCondition|null $condition = null): SequencePosition
    {
        Assert::eq($this->config->connection->getTransactionNestingLevel(), 0, 'Failed to commit events because a database transaction is active already');

        $parameters = [];
        $selects = [];
        $eventIndex = 0;
        $now = $this->config->clock->now();
        if ($events instanceof Event) {
            $events = Events::fromArray([$events]);
        }
        Assert::minCount($events, 1, 'At least one event is required to append');
        foreach ($events as $event) {
            $this->assertStorable($event);
            $selects[] = "SELECT :e{$eventIndex}_type type, :e{$eventIndex}_data data, :e{$eventIndex}_metadata" . ($this->config->isPostgreSQL() ? '::jsonb' : '') . " metadata, :e{$eventIndex}_tags" . ($this->config->isPostgreSQL() ? '::jsonb' : '') . " tags, :e{$eventIndex}_recordedAt" . ($this->config->isPostgreSQL() ? '::timestamp' : '') . ' recorded_at';
            try {
                $tags = json_encode($event->tags, JSON_THROW_ON_ERROR);
            } catch (JsonException $e) {
                throw new RuntimeException(sprintf('Failed to JSON encode tags: %s', $e->getMessage()), 1686304410, $e);
            }
            $parameters['e' . $eventIndex . '_type'] = $event->type->value;
            $parameters['e' . $eventIndex . '_data'] = $event->data->value;
            try {
                $parameters['e' . $eventIndex . '_metadata'] = json_encode($event->metadata->value, JSON_THROW_ON_ERROR);
            } catch (JsonException $e) {
                throw new RuntimeException(sprintf('Failed to JSON encode metadata: %s', $e->getMessage()), 1793840004, $e);
            }
            $parameters['e' . $eventIndex . '_tags'] = $tags;
            $parameters['e' . $eventIndex . '_recordedAt'] = $now->format('Y-m-d H:i:s');
            $eventIndex++;
        }
        $unionSelects = implode(' UNION ALL ', $selects);

        $statement = "INSERT INTO {$this->config->eventTableName} (type, data, metadata, tags, recorded_at) SELECT * FROM ( $unionSelects ) new_events";
        $parameterTypes = [];
        if ($condition !== null) {
            try {
                $conditionQueryBuilder = $this->config->connection->createQueryBuilder()->select('1')->from($this->config->eventTableName, 'events');
                $this->addDcbQueryConstraints($conditionQueryBuilder, $condition->failIfEventsMatch, $condition->after !== null ? 'sequence_number > :highestSequenceNumber' : null);
                if ($condition->after !== null) {
                    $conditionQueryBuilder->andWhere('events.sequence_number > :highestSequenceNumber');
                    $conditionQueryBuilder->setParameter('highestSequenceNumber', $condition->after->value);
                }
                $parameters = [...$parameters, ...$conditionQueryBuilder->getParameters()];
                $parameterTypes = $conditionQueryBuilder->getParameterTypes();
                $statement .= ' WHERE NOT EXISTS (' . $conditionQueryBuilder->getSQL() . ')';
            } catch (DbalException|JsonException $e) {
                throw new RuntimeException(sprintf('Failed to build the append condition: %s', $e->getMessage()), 1793840003, $e);
            }
        }
        $position = $this->commitStatement($statement, $parameters, $parameterTypes);
        if ($position !== null) {
            return $position;
        }
        if ($condition === null) {
            throw new RuntimeException('Failed to commit events: The database did not insert any rows', 1798290001);
        }
        throw $condition->after === null ? ConditionalAppendFailed::becauseMatchingEventsExist() : ConditionalAppendFailed::becauseMatchingEventsExistAfterSequencePosition($condition->after);
    }

    // -------------------------------------

    /**
     * The databases can't store every string, and some change it silently instead of failing
     *
     * @throws InvalidArgumentException
     */
    private function assertStorable(Event $event): void
    {
        if ($this->config->isSQLite()) {
            return;
        }
        // MariaDB replaces invalid bytes with "?"
        if (preg_match('//u', $event->data->value) !== 1) {
            throw new InvalidArgumentException(sprintf('The data of the event of type "%s" is not valid UTF-8, which the database cannot store', $event->type->value), 1798293601);
        }
        // the PostgreSQL driver passes strings NUL-terminated, so everything after a NUL byte would be lost
        if ($this->config->isPostgreSQL() && (str_contains($event->data->value, "\0") || str_contains($event->type->value, "\0"))) {
            throw new InvalidArgumentException('The type or data of an event contains a NUL byte, which PostgreSQL cannot store', 1798293602);
        }
    }

    /**
     * @param array<int<0, max>|string, mixed> $parameters
     * @param array<int<0, max>|string, ArrayParameterType|ParameterType|Type|string> $parameterTypes
     * @return SequencePosition|null the position of the last inserted event, or NULL if no event was inserted
     */
    private function commitStatement(string $statement, array $parameters, array $parameterTypes): SequencePosition|null
    {
        $retryWaitInterval = 0.005;
        $maxRetryAttempts = 10;
        $retryAttempt = 0;
        while (true) {
            $transactionStarted = false;
            $mysqlAdvisoryLockName = null;
            try {
                if ($this->config->isPostgreSQL()) {
                    // Sequence numbers are allocated at insert time but only become visible on commit. The lock is held
                    // until after the commit, so that a reader can never see a position before all lower ones.
                    // It has to be acquired in READ COMMITTED: In SERIALIZABLE the statement would take the snapshot
                    // before waiting for the lock, and the append condition would miss events committed in the meantime.
                    // See docs/decisions.md
                    $this->config->connection->executeStatement('BEGIN ISOLATION LEVEL READ COMMITTED');
                    $transactionStarted = true;
                    $this->config->connection->executeStatement("SET LOCAL lock_timeout = '30s'");
                    $this->config->connection->fetchOne('SELECT pg_advisory_xact_lock(hashtextextended(?, 0))', ['dcb_' . $this->config->eventTableName]);
                } elseif ($this->config->isMySQL()) {
                    // MySQL's SERIALIZABLE isolation does not acquire gap locks for complex INSERT...WHERE NOT EXISTS
                    // queries with derived subqueries, allowing phantom reads. We use an advisory lock instead to
                    // guarantee mutual exclusion during the check-then-insert operation.
                    $mysqlAdvisoryLockName = 'dcb_' . $this->config->eventTableName;
                    $lockAcquired = $this->config->connection->fetchOne('SELECT GET_LOCK(?, 30)', [$mysqlAdvisoryLockName]);
                    if (!is_numeric($lockAcquired) || (int) $lockAcquired !== 1) {
                        throw new RuntimeException(sprintf('Failed to acquire advisory lock "%s" for event store append', $mysqlAdvisoryLockName));
                    }
                }
                $position = $this->insertEvents($statement, $parameters, $parameterTypes);
                if ($transactionStarted) {
                    $this->config->connection->executeStatement('COMMIT');
                    $transactionStarted = false;
                }
                return $position;
            } catch (DeadlockException $e) {
                if ($retryAttempt >= $maxRetryAttempts) {
                    throw new RuntimeException(sprintf('Failed after %d retry attempts', $retryAttempt), 1686565685, $e);
                }
                usleep((int) ($retryWaitInterval * 1E6));
                $retryAttempt++;
                $retryWaitInterval *= 2;
            } catch (DbalException $e) {
                // MariaDB error 1467 ("Failed to read auto-increment value from storage engine") is a transient
                // concurrency failure under SERIALIZABLE isolation — treat it like a deadlock and retry
                if ($retryAttempt < $maxRetryAttempts && (int) $e->getCode() === 1467) {
                    usleep((int) ($retryWaitInterval * 1E6));
                    $retryAttempt++;
                    $retryWaitInterval *= 2;
                    continue;
                }
                throw new RuntimeException(sprintf('Failed to commit events (error code: %d): %s', (int) $e->getCode(), $e->getMessage()), 1685956215, $e);
            } finally {
                if ($transactionStarted) {
                    try {
                        $this->config->connection->executeStatement('ROLLBACK');
                    } catch (DbalException) {
                        // ignore – a failing rollback must not replace the original exception, the transaction ends with the connection
                    }
                }
                if ($mysqlAdvisoryLockName !== null) {
                    try {
                        $this->config->connection->fetchOne('SELECT RELEASE_LOCK(?)', [$mysqlAdvisoryLockName]);
                    } catch (\Throwable) {
                        // ignore – connection may already be closed
                    }
                }
            }
        }
    }

    /**
     * Executes the INSERT statement and determines the position of the last inserted event. On PostgreSQL and MySQL/MariaDB,
     * this has to be called while holding the append lock. See docs/decisions.md
     *
     * @param array<int<0, max>|string, mixed> $parameters
     * @param array<int<0, max>|string, ArrayParameterType|ParameterType|Type|string> $parameterTypes
     * @throws DbalException
     */
    private function insertEvents(string $statement, array $parameters, array $parameterTypes): SequencePosition|null
    {
        $connection = $this->config->connection;
        if ($this->config->isPostgreSQL()) {
            $position = $connection->fetchOne("WITH inserted AS ($statement RETURNING sequence_number) SELECT MAX(sequence_number) FROM inserted", $parameters, $parameterTypes);
        } elseif ((int) $connection->executeStatement($statement, $parameters, $parameterTypes) === 0) {
            return null;
        } elseif ($this->config->isMySQL()) {
            // LAST_INSERT_ID() is the position of the first event, and the following ones depend on auto_increment_increment.
            // The events are committed already: head() throws a RuntimeException rather than a DBAL exception, so that a failure isn't retried
            return $this->head();
        } else {
            $position = $connection->lastInsertId();
        }
        if ($position === null) {
            return null;
        }
        Assert::numeric($position);
        return SequencePosition::fromInteger((int) $position);
    }

    /**
     * Joins a derived table with the sequence numbers of all events matching $dcbQuery.
     *
     * The derived table is bounded, so that paging through the matching events doesn't collect all of them for every page (see docs/decisions.md):
     * - $positionCondition (which has to be repeated in the outer query) applies to each criterion, except for "onlyLastEvent" of a backwards read,
     *   because the last matching event before the position isn't the last matching event
     * - With a $limit, a query item with event types, but without tags and "onlyLastEvent", results in one criterion per event type
     *   that walks the index on (type, sequence_number) and stops after $limit rows. If all criteria are limited like this, the
     *   derived table is limited as well, so that only $limit events are joined. Criteria with tags are not limited, because the database could walk
     *   an index in the requested order, and scan the whole table if there are no matches
     *
     * @throws DbalException | JsonException
     */
    private function addDcbQueryConstraints(QueryBuilder $queryBuilder, Query $dcbQuery, string|null $positionCondition = null, int|null $limit = null, bool $backwards = false): void
    {
        if (!$dcbQuery->hasItems()) {
            return;
        }
        $this->config->resetUniqueParameterCount();
        $order = $backwards ? 'DESC' : 'ASC';
        $criterionStatements = [];
        $allCriteriaLimited = true;
        foreach ($dcbQuery as $dcbQueryItem) {
            $itemPositionCondition = $dcbQueryItem->onlyLastEvent && $backwards ? null : $positionCondition;
            if ($limit !== null && $dcbQueryItem->eventTypes !== null && $dcbQueryItem->tags === null && !$dcbQueryItem->onlyLastEvent) {
                foreach ($dcbQueryItem->eventTypes->toStringArray() as $eventType) {
                    $eventTypeParameterName = $this->config->createUniqueParameterName();
                    $criterionQueryBuilder = $this->createCriterionQueryBuilder($itemPositionCondition)
                        ->andWhere($this->eventTypeCondition("= :$eventTypeParameterName"))
                        ->setParameter($eventTypeParameterName, $eventType)
                        ->orderBy('sequence_number', $order)
                        ->setMaxResults($limit);
                    // SQLite doesn't support ORDER BY and LIMIT in members of a compound SELECT
                    $criterionStatements[] = 'SELECT sequence_number FROM (' . $criterionQueryBuilder->getSQL() . ') c';
                    self::mergeParameters($queryBuilder, $criterionQueryBuilder);
                }
                continue;
            }
            $allCriteriaLimited = false;
            $criterionQueryBuilder = $this->createCriterionQueryBuilder($itemPositionCondition);
            $this->applyDcbQueryItemConstraints($criterionQueryBuilder, $dcbQueryItem);
            if ($this->config->isMySQL() && $dcbQueryItem->onlyLastEvent && $dcbQueryItem->tags === null && count($dcbQueryItem->eventTypes?->toStringArray() ?? []) === 1) {
                // MAX() can't be read from the index because of the exact comparison of the event type, but the last entry can
                $criterionQueryBuilder->select('sequence_number')->orderBy('sequence_number', 'DESC')->setMaxResults(1);
                $criterionStatements[] = 'SELECT sequence_number FROM (' . $criterionQueryBuilder->getSQL() . ') c';
            } else {
                $criterionStatements[] = $criterionQueryBuilder->getSQL();
            }
            self::mergeParameters($queryBuilder, $criterionQueryBuilder);
        }
        $joinQueryBuilder = $this->config->connection->createQueryBuilder()
            ->select('sequence_number')
            ->from('(' . implode(' UNION ALL ', $criterionStatements) . ')', 'h')
            ->groupBy('h.sequence_number');
        if ($limit !== null && $allCriteriaLimited) {
            $joinQueryBuilder->orderBy('h.sequence_number', $order)->setMaxResults($limit);
        }
        $queryBuilder->innerJoin('events', '(' . $joinQueryBuilder->getSQL() . ')', 'eh', 'eh.sequence_number = events.sequence_number');
    }

    private function createCriterionQueryBuilder(string|null $positionCondition): QueryBuilder
    {
        $criterionQueryBuilder = $this->config->connection->createQueryBuilder()
            ->select('sequence_number')
            ->from($this->config->eventTableName, 'events');
        if ($positionCondition !== null) {
            $criterionQueryBuilder->andWhere($positionCondition);
        }
        return $criterionQueryBuilder;
    }

    private static function mergeParameters(QueryBuilder $queryBuilder, QueryBuilder $criterionQueryBuilder): void
    {
        $queryBuilder->setParameters([...$queryBuilder->getParameters(), ...$criterionQueryBuilder->getParameters()], [...$queryBuilder->getParameterTypes(), ...$criterionQueryBuilder->getParameterTypes()]);
    }

    /**
     * Alternative to {@see self::addDcbQueryConstraints()} for queries without "onlyLastEvent" that doesn't need a derived table.
     *
     * @throws JsonException
     */
    private function addDcbQueryWhereConstraints(QueryBuilder $queryBuilder, Query $dcbQuery): void
    {
        if (!$dcbQuery->hasItems()) {
            return;
        }
        $this->config->resetUniqueParameterCount();
        $itemConditions = [];
        foreach ($dcbQuery as $dcbQueryItem) {
            $itemConditions[] = '(' . implode(' AND ', $this->dcbQueryItemConditions($queryBuilder, $dcbQueryItem)) . ')';
        }
        $queryBuilder->andWhere('(' . implode(' OR ', $itemConditions) . ')');
    }

    /**
     * @throws JsonException
     */
    private function applyDcbQueryItemConstraints(QueryBuilder $queryBuilder, QueryItem $dcbQueryItem): void
    {
        foreach ($this->dcbQueryItemConditions($queryBuilder, $dcbQueryItem) as $condition) {
            $queryBuilder->andWhere($condition);
        }
        if ($dcbQueryItem->onlyLastEvent) {
            $queryBuilder->select('MAX(sequence_number) AS sequence_number');
        }
    }

    /**
     * The collation of the type column on MySQL/MariaDB ignores case and trailing spaces, so the bytes have to be compared as well.
     * The first comparison is still required, because only that one can use the index
     */
    private function eventTypeCondition(string $comparison): string
    {
        return $this->config->isMySQL() ? "type $comparison AND CAST(type AS BINARY) $comparison" : "type $comparison";
    }

    /**
     * @return list<string> conditions that have to be combined with AND. The required parameters are added to the $queryBuilder
     * @throws JsonException
     */
    private function dcbQueryItemConditions(QueryBuilder $queryBuilder, QueryItem $dcbQueryItem): array
    {
        $conditions = [];
        if ($dcbQueryItem->eventTypes !== null) {
            $eventTypesParameterName = $this->config->createUniqueParameterName();
            $conditions[] = $this->eventTypeCondition("IN (:$eventTypesParameterName)");
            $queryBuilder->setParameter($eventTypesParameterName, $dcbQueryItem->eventTypes->toStringArray(), ArrayParameterType::STRING);
        }
        if ($dcbQueryItem->tags !== null) {
            $tagsParameterName = $this->config->createUniqueParameterName();
            if ($this->config->isSQLite()) {
                $conditions[] = "NOT EXISTS(SELECT value FROM JSON_EACH(:$tagsParameterName) WHERE value NOT IN (SELECT value FROM JSON_EACH(tags)))";
            } elseif ($this->config->isPostgreSQL()) {
                $conditions[] = "tags @> :$tagsParameterName::jsonb";
            } else {
                $conditions[] = "JSON_CONTAINS(tags, :$tagsParameterName)";
            }
            $queryBuilder->setParameter($tagsParameterName, json_encode($dcbQueryItem->tags, JSON_THROW_ON_ERROR));
        }
        return $conditions;
    }

    /**
     * @param array<mixed> $row
     * @throws JsonException
     */
    private static function databaseRowToSequencedEvent(array $row): SequencedEvent
    {
        Assert::numeric($row['sequence_number']);
        Assert::string($row['recorded_at']);
        Assert::string($row['type']);
        Assert::string($row['data']);
        Assert::string($row['tags']);
        $tagsArray = json_decode($row['tags'], true, 512, JSON_THROW_ON_ERROR);
        Assert::isList($tagsArray);
        Assert::allString($tagsArray);
        Assert::string($row['metadata']);
        $recordedAt = DateTimeImmutable::createFromFormat('Y-m-d H:i:s', $row['recorded_at']);
        Assert::isInstanceOf($recordedAt, DateTimeImmutable::class);
        return new SequencedEvent(
            SequencePosition::fromInteger((int) $row['sequence_number']),
            $recordedAt,
            Event::create(
                $row['type'],
                $row['data'],
                $tagsArray,
                $row['metadata'],
            ),
        );
    }
}
