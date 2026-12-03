<?php

declare(strict_types=1);

namespace ProjectMigrationTool;

use Keboola\Component\UserException;
use Keboola\SnowflakeDbAdapter\Exception\RuntimeException;
use ProjectMigrationTool\Configuration\Config;
use ProjectMigrationTool\Snowflake\Helper;
use ProjectMigrationTool\Snowflake\ReplicationGroup;
use ProjectMigrationTool\Snowflake\Retry;
use Psr\Log\LoggerInterface;

class PrepareMigration
{
    private const MIGRATION_SHARE_PREFIX = 'MIGRATION_SHARE_';

    public function __construct(
        readonly Config $config,
        readonly array $databases,
        readonly Snowflake\Connection $sourceConnection,
        readonly Snowflake\Connection $destinationConnection,
        readonly LoggerInterface $logger,
        readonly ?Snowflake\Connection $migrateConnection = null,
    ) {
    }

    /**
     * @param ?callable(int):mixed $sleeper
     */
    public function createReplication(?callable $sleeper = null): void
    {
        $sleeper ??= fn(int $seconds): int => sleep($seconds);
        if ($this->sourceConnection->getRegion() === $this->destinationConnection->getRegion()) {
            // Same-region migration uses sharing only; no replication group needed.
            return;
        }
        if (!$this->migrateConnection) {
            throw new UserException('Migration connection is not set');
        }

        $groupName = ReplicationGroup::buildName($this->databases);

        // 1. Create (or ensure) the replication group on the SOURCE account, allowing the migrate
        //    account. The group name is derived from the database set, so an existing group with
        //    this name already has exactly these allowed databases (no membership reconcile needed).
        $this->logger->info(sprintf('Ensuring replication group "%s" on source account.', $groupName));
        $this->sourceConnection->query(ReplicationGroup::createOnSourceSql(
            $groupName,
            $this->databases,
            $this->migrateConnection->getOrganizationName(),
            $this->migrateConnection->getAccountName(),
        ));

        // 2. Create (or ensure) the replica replication group on the MIGRATE account. A new primary
        //    group can take a while to become visible on another account.
        $this->logger->info(sprintf('Ensuring replica replication group "%s" on migrate account.', $groupName));
        $migrateConnection = $this->migrateConnection;
        $createReplicaSql = ReplicationGroup::createReplicaSql(
            $groupName,
            $this->sourceConnection->getOrganizationName(),
            $this->sourceConnection->getAccountName(),
        );
        Retry::whileErrorContains(
            'does not exist or is not authorized',
            fn() => $migrateConnection->query($createReplicaSql),
            sleeper: $sleeper,
            logger: $this->logger,
            retryMessage: sprintf(
                'Primary replication group "%s" is not visible on the migrate account yet.',
                $groupName,
            ),
            exhaustedHint: 'The migrate account may not be enabled for replication with the source account.',
        );

        // 3. Ensure a warehouse to drive the refresh.
        $this->ensureMigrateWarehouse();

        // 4. Trigger the refresh on the migrate account and poll until complete.
        $this->logger->info(sprintf('Refreshing replication group "%s".', $groupName));
        $this->migrateConnection->query(ReplicationGroup::refreshSql($groupName));

        $replicationGroup = new ReplicationGroup();
        $replicationGroup->waitForRefresh(
            $groupName,
            fetchProgress: fn(): array => $migrateConnection->fetchAll(
                ReplicationGroup::refreshProgressSql($groupName)
            ),
            sleeper: $sleeper,
            clock: fn(): int => time(),
            logger: $this->logger,
            timeoutSeconds: $this->config->getReplicationRefreshTimeout(),
            pollIntervalSeconds: $this->config->getReplicationRefreshPollInterval(),
        );
    }

    private function ensureMigrateWarehouse(): void
    {
        assert($this->migrateConnection !== null);

        $this->migrateConnection->query(<<<SQL
CREATE WAREHOUSE IF NOT EXISTS "migrate"
    WITH WAREHOUSE_SIZE = 'Small'
        WAREHOUSE_TYPE = 'STANDARD'
        AUTO_SUSPEND = 300
        AUTO_RESUME = true
;
SQL);
        $this->migrateConnection->query('USE WAREHOUSE "migrate";');
    }

    public function createShare(): void
    {
        $sourceRegion = $this->sourceConnection->getRegion();
        $destinationRegion = $this->destinationConnection->getRegion();

        $connection = $this->sourceConnection;
        if ($sourceRegion !== $destinationRegion) {
            if (!$this->migrateConnection) {
                throw new UserException('Migration connection is not set');
            }
            $connection = $this->migrateConnection;
        }

        foreach ($this->databases as $database) {
            $shareName = sprintf('%s%s', self::MIGRATION_SHARE_PREFIX, strtoupper($database));

            $connection->query(sprintf(
                'CREATE SHARE IF NOT EXISTS %s;',
                Helper::quoteIdentifier($shareName)
            ));

            $connection->query(sprintf(
                'GRANT USAGE ON DATABASE %s TO SHARE %s;',
                Helper::quoteIdentifier($database),
                Helper::quoteIdentifier($shareName)
            ));

            $connection->query(sprintf(
                'GRANT USAGE ON ALL SCHEMAS IN DATABASE %s TO SHARE %s;',
                Helper::quoteIdentifier($database),
                Helper::quoteIdentifier($shareName)
            ));

            $connection->query(sprintf(
                'GRANT SELECT ON ALL TABLES IN DATABASE %s TO SHARE %s;',
                Helper::quoteIdentifier($database),
                Helper::quoteIdentifier($shareName)
            ));

            $connection->query(sprintf(
                'ALTER SHARE %s ADD ACCOUNT=%s;',
                Helper::quoteIdentifier($shareName),
                $this->destinationConnection->getAccount()
            ));
        }
    }

    public function createDatabasesFromShares(): void
    {
        $sourceRegion = $this->sourceConnection->getRegion();
        $destinationRegion = $this->destinationConnection->getRegion();

        $connection = $this->sourceConnection;
        if ($sourceRegion !== $destinationRegion) {
            if (!$this->migrateConnection) {
                throw new UserException('Migration connection is not set');
            }
            $connection = $this->migrateConnection;
        }

        foreach ($this->databases as $database) {
            $shareDbName = $database . '_SHARE';

            $this->destinationConnection->query(sprintf(
                'DROP DATABASE IF EXISTS %s;',
                Helper::quoteIdentifier($shareDbName)
            ));

            $shareName = self::MIGRATION_SHARE_PREFIX . $database;
            try {
                $this->destinationConnection->query(sprintf(
                    'CREATE DATABASE %s FROM SHARE IDENTIFIER(\'%s.%s\');',
                    Helper::quoteIdentifier($shareDbName),
                    $connection->getAccount(),
                    $shareName
                ));
            } catch (RuntimeException $e) {
                if (str_contains($e->getMessage(), 'Insufficient privileges')
                    || str_contains($e->getMessage(), 'SQL access control error')
                ) {
                    throw new UserException(sprintf(
                        'Insufficient privileges to create database "%s" from share "%s". ' .
                        'The destination Snowflake user needs the IMPORT SHARE privilege ' .
                        'or a role with sufficient permissions to create databases from shares. ' .
                        'Original error: %s',
                        $shareDbName,
                        $shareName,
                        $e->getMessage()
                    ), 0, $e);
                }
                throw $e;
            }
        }
    }
}
