# Migrating ClickHouse object-store tables to the unpartitioned layout

New deployments create unpartitioned tables. Existing tables created with the
legacy `PARTITION BY cityHash64(object_key) % 64` layout keep working — the
schema validation accepts both — so migrating is optional. Migrate when you
want the ~64x lower part counts (and correspondingly cheaper mutations and
merges) on an existing deployment.

**Before upgrading the image, whether or not you migrate:** remove
`storage.clickhouse.partition_count` from your YAML config and drop any
`-storage.clickhouse.partition-count` flag. The setting no longer exists and
Pyroscope rejects unknown config fields, so the new image will not start while
either is present.

The docker-compose commands below run from `tools/clickhouse-object-store/`
and pick the stack through `COMPOSE_FILE`, which `docker compose` reads from
the environment. Run **only one** of the following, for the stack you use, so
every stop/start hits the same Pyroscope.

Default stack:

```bash
export COMPOSE_FILE=docker-compose.yml PROJECT=clickhouse-object-store
```

Standalone stack:

```bash
export COMPOSE_FILE=docker-compose.standalone.yml PROJECT=pyroscope-clickhouse
```

Two options:

## Option 1: reset (simplest, loses profiling history)

```sql
DROP TABLE IF EXISTS <db>.pyroscope_objects_latest_mv;
DROP TABLE IF EXISTS <db>.pyroscope_objects_latest;
DROP TABLE IF EXISTS <db>.pyroscope_object_chunks;
DROP TABLE IF EXISTS <db>.pyroscope_objects;
```

Also wipe the metastore state (it references the deleted blocks), then restart
Pyroscope with `auto_create_tables: true`. In the docker-compose deployment
(the volume is prefixed with the Compose project name):

```bash
docker compose down pyroscope
docker volume rm "${PROJECT}_pyroscope-metastore-data"
# run the DROP TABLE statements above, then:
docker compose up -d pyroscope
```

## Option 2: copy (keeps history, ~10 minutes of write downtime)

The `_latest` aggregate table and materialized view names are derived from the
objects table name, so the copy has to finish with the original names.

1. **Stop every Pyroscope process that uses these tables** — all writers and
   the cleaner. Any row written after the copy and before the rename is lost
   with the old table. In the docker-compose stack there is a single process:

   ```bash
   docker compose stop pyroscope
   ```

   In a distributed deployment (e.g. Kubernetes), scale every component that
   is configured with this ClickHouse storage to zero instead.

2. **Create the new tables** (unpartitioned; adjust `<db>` and table names to
   your config):

   ```sql
   CREATE TABLE <db>.objects_new
   (
       object_key String,
       generation UUID,
       object_size UInt64,
       chunk_count UInt32,
       chunk_size UInt32,
       state Enum8('pending' = 1, 'committed' = 2, 'deleted' = 3),
       version UInt64,
       lease_expires_at DateTime64(3, 'UTC'),
       event_at DateTime64(3, 'UTC') DEFAULT now64(3)
   )
   ENGINE = MergeTree
   ORDER BY (object_key, version, generation, state)
   SETTINGS old_parts_lifetime = 60;

   CREATE TABLE <db>.chunks_new
   (
       object_key String CODEC(ZSTD(1)),
       generation UUID,
       chunk_index UInt32 CODEC(ZSTD(1)),
       data String CODEC(ZSTD(1)),
       created_at DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
   )
   ENGINE = MergeTree
   ORDER BY (object_key, generation, chunk_index)
   SETTINGS old_parts_lifetime = 60;
   ```

3. **Copy the visible rows** (lightweight-deleted rows are skipped
   automatically). Name the columns: `SELECT *` maps by position, and an
   existing table whose physical column order differs (schema validation only
   matches by name) would silently swap same-typed values such as
   `chunk_count` and `chunk_size`:

   ```sql
   INSERT INTO <db>.objects_new
       (object_key, generation, object_size, chunk_count, chunk_size, state, version, lease_expires_at, event_at)
   SELECT object_key, generation, object_size, chunk_count, chunk_size, state, version, lease_expires_at, event_at
   FROM <db>.pyroscope_objects;

   INSERT INTO <db>.chunks_new
       (object_key, generation, chunk_index, data, created_at)
   SELECT object_key, generation, chunk_index, data, created_at
   FROM <db>.pyroscope_object_chunks;
   ```

   `INSERT ... SELECT` is not atomic and non-replicated MergeTree does not
   deduplicate retried inserts, so a failed copy can leave partial data that a
   plain re-run would duplicate (duplicate chunks make the object unreadable).
   If either insert fails, empty both targets and start this step over:

   ```sql
   TRUNCATE TABLE <db>.objects_new;
   TRUNCATE TABLE <db>.chunks_new;
   ```

   Before moving on, check that the row counts match (Pyroscope is still
   stopped, so the source tables are not changing):

   ```sql
   SELECT (SELECT count() FROM <db>.pyroscope_objects)       = (SELECT count() FROM <db>.objects_new) AS objects_ok,
          (SELECT count() FROM <db>.pyroscope_object_chunks) = (SELECT count() FROM <db>.chunks_new)  AS chunks_ok;
   ```

4. **Swap names and drop the old aggregate objects** (the `_latest` table and
   view are rebuilt from the copied manifests in the next step):

   ```sql
   DROP TABLE <db>.pyroscope_objects_latest_mv;
   DROP TABLE <db>.pyroscope_objects_latest;
   RENAME TABLE <db>.pyroscope_objects        TO <db>.objects_old,
                <db>.pyroscope_object_chunks TO <db>.chunks_old,
                <db>.objects_new             TO <db>.pyroscope_objects,
                <db>.chunks_new              TO <db>.pyroscope_object_chunks;
   ```

5. **Recreate the `_latest` aggregate table and view, and backfill it** —
   the materialized view only sees new inserts, so the aggregate state must
   be seeded from the copied manifests before Pyroscope starts serving:

   ```sql
   CREATE TABLE <db>.pyroscope_objects_latest
   (
       object_key String,
       manifest AggregateFunction(argMax, Tuple(UUID, UInt64, UInt32, UInt32, Enum8('pending' = 1, 'committed' = 2, 'deleted' = 3), UInt64, DateTime64(3, 'UTC'), DateTime64(3, 'UTC')), Tuple(UInt64, UUID))
   )
   ENGINE = AggregatingMergeTree
   ORDER BY object_key
   SETTINGS old_parts_lifetime = 60;

   CREATE MATERIALIZED VIEW <db>.pyroscope_objects_latest_mv
   TO <db>.pyroscope_objects_latest
   AS SELECT
       object_key,
       argMaxState(
           tuple(generation, object_size, chunk_count, chunk_size, state, version, lease_expires_at, event_at),
           tuple(version, generation)
       ) AS manifest
   FROM <db>.pyroscope_objects
   WHERE state IN ('committed', 'deleted')
   GROUP BY object_key;

   INSERT INTO <db>.pyroscope_objects_latest
   SELECT object_key,
          argMaxState(
              tuple(generation, object_size, chunk_count, chunk_size, state, version, lease_expires_at, event_at),
              tuple(version, generation)
          ) AS manifest
   FROM <db>.pyroscope_objects
   WHERE state IN ('committed', 'deleted')
   GROUP BY object_key;
   ```

6. **Verify the copy while Pyroscope is still stopped** — once it starts,
   new uploads and the cleaner change the new tables, so the old and new
   tables are no longer comparable:

   ```sql
   -- both pairs must match
   SELECT count() FROM <db>.pyroscope_objects;
   SELECT count() FROM <db>.objects_old;
   SELECT count() FROM <db>.pyroscope_object_chunks;
   SELECT count() FROM <db>.chunks_old;

   -- every key must resolve to the same latest manifest in old and new; expect 0
   SELECT count()
   FROM
   (
       SELECT object_key, argMax(tuple(generation, object_size, chunk_count, chunk_size, state, version, lease_expires_at, event_at), tuple(version, generation)) AS m
       FROM <db>.pyroscope_objects
       WHERE state IN ('committed', 'deleted')
       GROUP BY object_key
   ) AS n
   FULL OUTER JOIN
   (
       SELECT object_key, argMax(tuple(generation, object_size, chunk_count, chunk_size, state, version, lease_expires_at, event_at), tuple(version, generation)) AS m
       FROM <db>.objects_old
       WHERE state IN ('committed', 'deleted')
       GROUP BY object_key
   ) AS o USING (object_key)
   WHERE n.m != o.m
   SETTINGS join_use_nulls = 0; -- a key missing on one side must compare unequal, not NULL
   ```

7. **Start Pyroscope**, check that profiles still query and new ingestion
   works, then drop the old tables:

   ```bash
   docker compose up -d pyroscope
   ```

   ```sql
   DROP TABLE <db>.objects_old;
   DROP TABLE <db>.chunks_old;
   ```
