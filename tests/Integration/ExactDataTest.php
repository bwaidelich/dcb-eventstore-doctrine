<?php

declare(strict_types=1);

namespace Wwwision\DCBEventStoreDoctrine\Tests\Integration;

use Doctrine\DBAL\Configuration;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\PostgreSQLPlatform;
use Doctrine\DBAL\Platforms\SQLitePlatform;
use Doctrine\DBAL\Schema\DefaultSchemaManagerFactory;
use Doctrine\DBAL\Tools\DsnParser;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Wwwision\DCBEventStore\AppendCondition\AppendCondition;
use Wwwision\DCBEventStore\Event\Event;
use Wwwision\DCBEventStore\Event\Events;
use Wwwision\DCBEventStore\Exceptions\ConditionalAppendFailed;
use Wwwision\DCBEventStore\Query\Query;
use Wwwision\DCBEventStore\Query\QueryItem;
use Wwwision\DCBEventStore\ReadOptions;
use Wwwision\DCBEventStore\SequencedEvent\SequencedEvent;
use Wwwision\DCBEventStoreDoctrine\DoctrineEventStore;

use function array_map;
use function getenv;
use function is_string;
use function iterator_to_array;

/**
 * Event types are compared exactly, and event data is returned unchanged or rejected
 */
#[CoversClass(DoctrineEventStore::class)]
final class ExactDataTest extends TestCase
{
    private const TABLE = 'dcb_exact_data_test';

    private Connection $connection;
    private DoctrineEventStore $eventStore;

    protected function setUp(): void
    {
        $dsn = getenv('DCB_TEST_DSN');
        $config = new Configuration();
        $config->setSchemaManagerFactory(new DefaultSchemaManagerFactory());
        // doctrine/dbal 3.6.0 fails to parse the equivalent "pdo-sqlite:///events_test.sqlite"
        $this->connection = DriverManager::getConnection((new DsnParser())->parse(is_string($dsn) ? $dsn : 'pdo-sqlite://localhost/events_test.sqlite'), $config);
        $this->connection->executeStatement('DROP TABLE IF EXISTS ' . self::TABLE);
        $this->eventStore = DoctrineEventStore::create($this->connection, self::TABLE);
        $this->eventStore->setup();
    }

    protected function tearDown(): void
    {
        $this->connection->executeStatement('DROP TABLE IF EXISTS ' . self::TABLE);
        $this->connection->close();
    }

    /**
     * The queries result in different SQL, see docs/decisions.md
     *
     * @return iterable<string, array{Query, ReadOptions|null, list<string>}>
     */
    public static function queries(): iterable
    {
        yield 'one type' => [Query::fromItems(QueryItem::create('Foo')), null, ['Foo']];
        yield 'one type with tag' => [Query::fromItems(QueryItem::create('Foo', 't')), null, ['Foo']];
        yield 'several types' => [Query::fromItems(QueryItem::create(['Foo', 'Bar'])), null, ['Foo', 'Bar']];
        yield 'several types with limit' => [Query::fromItems(QueryItem::create(['Foo', 'Bar'])), ReadOptions::create(limit: 2), ['Foo', 'Bar']];
        yield 'several types with limit, backwards' => [Query::fromItems(QueryItem::create(['Foo', 'Bar'])), ReadOptions::create(limit: 1, backwards: true), ['Bar']];
        yield 'only last event of one type' => [Query::fromItems(QueryItem::create('Foo', onlyLastEvent: true)), null, ['Foo']];
        yield 'only last event of one type with tag' => [Query::fromItems(QueryItem::create('Foo', 't', onlyLastEvent: true)), null, ['Foo']];
        yield 'only last event of several types' => [Query::fromItems(QueryItem::create(['Foo', 'Bar'], onlyLastEvent: true)), null, ['Bar']];
        yield 'type without events' => [Query::fromItems(QueryItem::create('fOO')), null, []];
        yield 'only last event of type without events' => [Query::fromItems(QueryItem::create('fOO', onlyLastEvent: true)), null, []];
    }

    /**
     * @param list<string> $expectedTypes
     */
    #[Test]
    #[DataProvider('queries')]
    public function event_types_are_compared_exactly(Query $query, ReadOptions|null $options, array $expectedTypes): void
    {
        $this->appendEventsOfTypes('FOO', 'Foo', 'foo', 'Foo ', 'Bar', 'BAR');

        $events = iterator_to_array($this->eventStore->read($query, $options), false);
        self::assertSame($expectedTypes, array_map(static fn(SequencedEvent $event) => $event->event->type->value, $events));
    }

    #[Test]
    public function an_append_condition_ignores_events_whose_type_only_differs_in_case(): void
    {
        $condition = AppendCondition::create(Query::fromItems(QueryItem::create('Foo')));
        $this->appendEventsOfTypes('foo');

        $this->eventStore->append(Event::create('Foo', ''), $condition);

        $this->expectException(ConditionalAppendFailed::class);
        $this->eventStore->append(Event::create('Foo', ''), $condition);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function unusualData(): iterable
    {
        yield 'NUL byte' => ["a\0b"];
        yield 'invalid UTF-8' => ["a\xFFb"];
        yield 'control characters and emoji' => ["\x01\r\n\t😀"];
        yield 'empty' => [''];
    }

    #[Test]
    #[DataProvider('unusualData')]
    public function event_data_is_returned_unchanged_or_rejected(string $data): void
    {
        $platform = $this->connection->getDatabasePlatform();
        $isRejected = match ($data) {
            "a\0b" => $platform instanceof PostgreSQLPlatform,
            "a\xFFb" => !$platform instanceof SQLitePlatform,
            default => false,
        };
        $exception = null;
        try {
            $this->eventStore->append(Events::fromArray([Event::create('Foo', 'valid'), Event::create('Foo', $data)]));
        } catch (InvalidArgumentException $exception) {
        }

        self::assertSame($isRejected, $exception !== null);
        $events = iterator_to_array($this->eventStore->read(Query::all()), false);
        self::assertSame($isRejected ? [] : ['valid', $data], array_map(static fn(SequencedEvent $event) => $event->event->data->value, $events));
    }

    private function appendEventsOfTypes(string ...$types): void
    {
        $this->eventStore->append(Events::fromArray(array_map(static fn(string $type) => Event::create($type, '', 't'), $types)));
    }
}
