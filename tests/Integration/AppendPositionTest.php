<?php

declare(strict_types=1);

namespace Wwwision\DCBEventStoreDoctrine\Tests\Integration;

use Doctrine\DBAL\Configuration;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Driver\AbstractException;
use Doctrine\DBAL\Driver as DriverInterface;
use Doctrine\DBAL\Driver\Connection as DriverConnection;
use Doctrine\DBAL\Driver\Middleware;
use Doctrine\DBAL\Driver\Middleware\AbstractConnectionMiddleware;
use Doctrine\DBAL\Driver\Middleware\AbstractDriverMiddleware;
use Doctrine\DBAL\Driver\Result;
use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\AbstractMySQLPlatform;
use Doctrine\DBAL\Schema\DefaultSchemaManagerFactory;
use Doctrine\DBAL\Tools\DsnParser;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Wwwision\DCBEventStore\Event\Event;
use Wwwision\DCBEventStore\Event\Events;
use Wwwision\DCBEventStore\Query\Query;
use Wwwision\DCBEventStoreDoctrine\DoctrineEventStore;

use function array_map;
use function getenv;
use function is_string;
use function iterator_to_array;
use function str_starts_with;

/**
 * MySQL and MariaDB can't return the position from the insert itself, see docs/decisions.md
 */
#[CoversClass(DoctrineEventStore::class)]
final class AppendPositionTest extends TestCase
{
    private const TABLE = 'dcb_append_position_test';

    private string $dsn;
    private Connection $connection;
    private DoctrineEventStore $eventStore;

    protected function setUp(): void
    {
        $dsn = getenv('DCB_TEST_DSN');
        // doctrine/dbal 3.6.0 fails to parse the equivalent "pdo-sqlite:///events_test.sqlite"
        $this->dsn = is_string($dsn) ? $dsn : 'pdo-sqlite://localhost/events_test.sqlite';
        $this->connection = $this->connect();
        if (!$this->connection->getDatabasePlatform() instanceof AbstractMySQLPlatform) {
            self::markTestSkipped('Only relevant for MySQL and MariaDB');
        }
        $this->connection->executeStatement('DROP TABLE IF EXISTS ' . self::TABLE);
        $this->eventStore = DoctrineEventStore::create($this->connection, self::TABLE);
        $this->eventStore->setup();
    }

    protected function tearDown(): void
    {
        if ($this->connection->getDatabasePlatform() instanceof AbstractMySQLPlatform) {
            $this->connection->executeStatement('DROP TABLE IF EXISTS ' . self::TABLE);
        }
        $this->connection->close();
    }

    #[Test]
    public function append_returns_the_last_position_if_positions_are_not_consecutive(): void
    {
        $this->connection->executeStatement('SET SESSION auto_increment_increment = 5');

        $position = $this->eventStore->append(self::events('a', 'b', 'c'));

        $sequencedEvents = iterator_to_array($this->eventStore->read(Query::all()), false);
        self::assertCount(3, $sequencedEvents);
        self::assertSame(10, $sequencedEvents[2]->position->value - $sequencedEvents[0]->position->value);
        self::assertSame($sequencedEvents[2]->position->value, $position->value);
    }

    #[Test]
    public function events_are_not_appended_twice_if_determining_the_position_fails(): void
    {
        $failingConnection = $this->connect(new FailingHeadMiddleware());
        $eventStore = DoctrineEventStore::create($failingConnection, self::TABLE);

        try {
            $eventStore->append(self::events('a', 'b'));
            self::fail('Expected an exception');
        } catch (RuntimeException $e) {
            self::assertStringContainsString('Some deadlock', $e->getMessage());
        } finally {
            $failingConnection->close();
        }
        self::assertCount(2, iterator_to_array($this->eventStore->read(Query::all()), false));
    }

    // -------------------------------------

    private static function events(string ...$data): Events
    {
        return Events::fromArray(array_map(static fn(string $value) => Event::create('SomeEvent', $value), $data));
    }

    private function connect(Middleware|null $middleware = null): Connection
    {
        $config = new Configuration();
        $config->setSchemaManagerFactory(new DefaultSchemaManagerFactory());
        if ($middleware !== null) {
            $config->setMiddlewares([$middleware]);
        }
        return DriverManager::getConnection((new DsnParser())->parse($this->dsn), $config);
    }
}

/**
 * Fails to determine the head with an error that append() retries if it occurs during the insert
 */
final class FailingHeadMiddleware implements Middleware
{
    public function wrap(DriverInterface $driver): DriverInterface
    {
        return new class ($driver) extends AbstractDriverMiddleware {
            public function connect(array $params): DriverConnection
            {
                return new class (parent::connect($params)) extends AbstractConnectionMiddleware {
                    public function query(string $sql): Result
                    {
                        if (str_starts_with($sql, 'SELECT MAX(sequence_number)')) {
                            throw new class ('Some deadlock', '40001', 1213) extends AbstractException {};
                        }
                        return parent::query($sql);
                    }
                };
            }
        };
    }
}
