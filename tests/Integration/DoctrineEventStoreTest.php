<?php

declare(strict_types=1);

namespace Wwwision\DCBEventStoreDoctrine\Tests\Integration;

use Doctrine\DBAL\Configuration;
use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\PostgreSQLPlatform;
use Doctrine\DBAL\Platforms\SQLitePlatform;
use Doctrine\DBAL\Schema\DefaultSchemaManagerFactory;
use Doctrine\DBAL\Tools\DsnParser;
use PHPUnit\Framework\Attributes\CoversClass;
use Wwwision\DCBEventStore\AppendCondition\AppendCondition;
use Wwwision\DCBEventStore\Event\Event;
use Wwwision\DCBEventStore\Event\Events;
use Wwwision\DCBEventStore\EventStore;
use Wwwision\DCBEventStore\Exceptions\ConditionalAppendFailed;
use Wwwision\DCBEventStore\InMemoryEventStore\InMemoryEventStore;
use Wwwision\DCBEventStore\Query\Query;
use Wwwision\DCBEventStore\Query\QueryItem;
use Wwwision\DCBEventStore\ReadOptions;
use Wwwision\DCBEventStore\Tests\Integration\EventStoreTestBase;
use Wwwision\DCBEventStoreDoctrine\DoctrineEventStore;

use Wwwision\DCBEventStoreDoctrine\DoctrineEventStoreConfiguration;

use function array_map;
use function getenv;
use function is_string;
use function iterator_to_array;
use function json_encode;
use function sprintf;

#[CoversClass(DoctrineEventStore::class)]
final class DoctrineEventStoreTest extends EventStoreTestBase
{
    protected function createEventStore(): DoctrineEventStore
    {
        $eventTableName = 'dcb_events_test';

        $dsn = getenv('DCB_TEST_DSN');
        if (!is_string($dsn)) {
            // doctrine/dbal 3.6.0 fails to parse the equivalent "pdo-sqlite:///events_test.sqlite"
            $dsn = 'pdo-sqlite://localhost/events_test.sqlite';
        }

        $config = new Configuration();
        $config->setSchemaManagerFactory(new DefaultSchemaManagerFactory());
        $connection = DriverManager::getConnection((new DsnParser())->parse($dsn), $config);
        $eventStoreConfiguration = DoctrineEventStoreConfiguration::create($connection, $eventTableName)
            ->withClock($this->getTestClock());
        $eventStore = new DoctrineEventStore($eventStoreConfiguration);
        $eventStore->setup();
        if ($connection->getDatabasePlatform() instanceof SQLitePlatform) {
            $connection->executeStatement('DELETE FROM ' . $eventTableName);
            $connection->executeStatement('UPDATE SQLITE_SEQUENCE SET SEQ=0 WHERE NAME="' . $eventTableName . '"');
        } elseif ($connection->getDatabasePlatform() instanceof PostgreSQLPlatform) {
            $connection->executeStatement('TRUNCATE TABLE ' . $eventTableName . ' RESTART IDENTITY');
        } else {
            $connection->executeStatement('TRUNCATE TABLE ' . $eventTableName);
        }
        return $eventStore;
    }

    /**
     * read() builds different SQL depending on the query, position, limit and direction (see docs/decisions.md).
     * This compares all combinations with the reference implementation
     */
    public function test_read_returns_the_same_events_as_the_reference_implementation(): void
    {
        [$eventStore, $reference] = $this->createEventStoreAndReferenceWithFixtureEvents();
        $readOptionCombinations = [null];
        foreach ([null, 1, 7, 20, 39, 45] as $from) {
            foreach ([null, 1, 3, 100] as $limit) {
                foreach ([false, true] as $backwards) {
                    $readOptionCombinations[] = ReadOptions::create(from: $from, limit: $limit, backwards: $backwards);
                }
            }
        }
        foreach (self::fixtureQueries() as $queryName => $query) {
            foreach ($readOptionCombinations as $options) {
                self::assertSame(
                    self::positions($reference, $query, $options),
                    self::positions($eventStore, $query, $options),
                    sprintf('Query "%s" with options %s', $queryName, json_encode($options)),
                );
            }
        }
    }

    public function test_append_condition_has_the_same_result_as_the_reference_implementation(): void
    {
        [$eventStore, $reference] = $this->createEventStoreAndReferenceWithFixtureEvents();
        foreach (self::fixtureQueries() as $queryName => $query) {
            foreach ([null, 1, 7, 20, 39, 40] as $after) {
                $condition = AppendCondition::create($query, $after);
                // The probe event only matches Query::all(), so that both event stores stay in sync
                $probe = Event::create('Probe', '{}');
                self::assertSame(
                    self::appendSucceeds($reference, $probe, $condition),
                    self::appendSucceeds($eventStore, $probe, $condition),
                    sprintf('Query "%s" after %s', $queryName, json_encode($after)),
                );
            }
        }
    }

    /**
     * @return array{EventStore, EventStore}
     */
    private function createEventStoreAndReferenceWithFixtureEvents(): array
    {
        $eventStore = $this->createEventStore();
        $reference = InMemoryEventStore::create();
        $types = ['A', 'B', 'A', 'C', 'A', 'D', 'B', 'A'];
        $events = [];
        for ($i = 0; $i < 40; $i++) {
            $events[] = Event::create($types[($i * 7) % 8], '{}', ['t:' . ($i % 3), 'u:' . ($i % 5)]);
        }
        $eventStore->append(Events::fromArray($events));
        $reference->append(Events::fromArray($events));
        return [$eventStore, $reference];
    }

    /**
     * @return array<string, Query>
     */
    private static function fixtureQueries(): array
    {
        return [
            'all' => Query::all(),
            'one type' => Query::fromItems(QueryItem::create(eventTypes: ['B'])),
            'two types' => Query::fromItems(QueryItem::create(eventTypes: ['B', 'C'])),
            'three types including one without events' => Query::fromItems(QueryItem::create(eventTypes: ['C', 'D', 'X'])),
            'overlapping items with types' => Query::fromItems(QueryItem::create(eventTypes: ['A', 'B']), QueryItem::create(eventTypes: ['B', 'C'])),
            'types and tags' => Query::fromItems(QueryItem::create(eventTypes: ['A', 'B'], tags: ['t:1'])),
            'tags only' => Query::fromItems(QueryItem::create(tags: ['t:2', 'u:3'])),
            'tags without matches' => Query::fromItems(QueryItem::create(tags: ['t:x'])),
            'items with types and with tags' => Query::fromItems(QueryItem::create(eventTypes: ['C', 'D']), QueryItem::create(tags: ['u:1'])),
            'only last event of types' => Query::fromItems(QueryItem::create(eventTypes: ['A', 'C'], onlyLastEvent: true)),
            'only last event and items with types' => Query::fromItems(QueryItem::create(eventTypes: ['B'], onlyLastEvent: true), QueryItem::create(eventTypes: ['C', 'D'])),
            'only last event with tags and item with tags' => Query::fromItems(QueryItem::create(eventTypes: ['A'], tags: ['u:2'], onlyLastEvent: true), QueryItem::create(tags: ['t:0'])),
        ];
    }

    /**
     * @return list<int>
     */
    private static function positions(EventStore $eventStore, Query $query, ReadOptions|null $options): array
    {
        return array_map(static fn($sequencedEvent) => $sequencedEvent->position->value, iterator_to_array($eventStore->read($query, $options), false));
    }

    private static function appendSucceeds(EventStore $eventStore, Event $event, AppendCondition $condition): bool
    {
        try {
            $eventStore->append($event, $condition);
        } catch (ConditionalAppendFailed) {
            return false;
        }
        return true;
    }
}
