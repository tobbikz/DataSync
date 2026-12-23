# Go-live checklist (first production / pilot)

Use before the first shared or production install. Pin a release tag (`v1.2.0+`).

UI (default): http://127.0.0.1:3000 · Kafka: `127.0.0.1:9092`.

## 0. Ship the bits

- [x] Tag and push release (`git push origin v1.2.0`) when you cut one
- [ ] Customer / host can clone this repo and run `./install.sh initial` (or load prebuilt images if you publish them)
- [ ] PostgreSQL reachable for **datasync** (catalog) and **DataLake** (sink)

## 1. Access & secrets

- [ ] `config.json` created from `config.json.example` (mode `600`); never committed
- [ ] Strong passwords for catalog + lake PG users (not lab `DataSync_Dev1!`)
- [ ] `DATASYNC_UI_PASSWORD` and `DATASYNC_UI_SECRET` set (not defaults)
- [ ] UI / Kafka / PG not on the public internet without TLS + ACL (prefer loopback + VPN / reverse proxy)
- [ ] Source CDC accounts are least-privilege and stored in `cdc_catalog.connections`

## 2. First 15 minutes (ops)

1. `./install.sh initial` (or `start`) — Kafka + daemon + UI up
2. Open UI → log in → **Connections** → add / test a source
3. Run **discover** (UI or `DataSync discover`)
4. Onboard tables → **full-load** one small table end-to-end
5. Confirm rows in the lake + catalog health / lag look sane
6. Leave the **daemon** running; watch apply / quarantine / logs
7. If a full-load child stays alive with frozen `full_load_checkpoint.updated_at`, the daemon kills it after 8 minutes and records `last_error`. Schema ensure skips `020`/`021` when the catalog is already current so a wraparound vacuum on `apply_dedup` does not keep `catalog` exclusively locked. Apply workers `DISCARD TEMP` after each lake table batch so leftover `cdc_stg_*` heaps cannot hold back freeze on the lake.
8. Leave `cdc.lake_analyze` at true unless you must pause statistics maintenance. After each successful full load the daemon ANALYZEs the lake table (2 minute cap). A committed `ALTER COLUMN ... TYPE` ANALYZEs only the changed columns. An hourly background thread ANALYZEs partitioned parents that have rows but missing or stale statistics (7 days), one table at a time, and skips a failed table for 24 hours. Set `"lake_analyze": false` in the `cdc` block to disable all of that. Autovacuum still analyzes ordinary tables and leaf partitions; it never analyzes partitioned parents.

## 3. Source prep (per engine)

| Engine | Prep |
|--------|------|
| MariaDB / MySQL | Binlog `ROW` + `FULL` image; CDC user with REPLICATION privileges |
| SQL Server | CDC or change-tracking enabled on the DB/tables you onboard |
| MongoDB | Replica set; change-stream capable user |

- [ ] Preflight / `test-connection` green before full-load
- [ ] Quarantine recovery known: `DataSync unquarantine` (see [`SECURITY.md`](SECURITY.md) / operator notes)
- [ ] Existing catalogs: stop DataSync and run [`tools/sql/apply_dedup_partition_swap.sql`](tools/sql/apply_dedup_partition_swap.sql) so `cdc_catalog.apply_dedup` is daily-partitioned. The daemon never renames or drops the old heap.
- [ ] `apply_dedup` keeps 3 days. Before any replay or rewind older than that window, delete `cdc_catalog.apply_dedup` rows for that `catalog_id`. Otherwise recent events are skipped as already seen while older events re-apply, leaving stale lake rows. Paths that can rewind past retention: `DataSync unquarantine` (`kafka_replay_requested` seek to stored `apply_position.kafka_offset`), full-load onboard Kafka offset reset (`execute_kafka_onboard_reset` / `reset_apply_consumer_offset`), `capture_during_full_load` window replay, Kafka at-least-once redelivery after a crash, optional MSSQL idle-slot replay (`mssql_replay_on_idle`), and a manual consumer-group offset reset.

## 4. Durability & ops

- [ ] Disk watch on `./kafka-data` (retention tuned in `docker-compose.yml`)
- [ ] Catalog + lake backups scheduled (PG dump / your platform standard)
- [ ] Optional: enable [`DataSync.service`](DataSync.service) for reboot persistence
- [ ] Who may run `install.sh start|stop` and rebuild images is documented

## 5. Smoke after cutover

```bash
docker compose run --rm datasync test-connection
docker compose run --rm datasync discover
# UI: dashboard → connections → catalog → logs
```

- [ ] Capture advancing; apply lag acceptable
- [ ] No unexpected quarantine growth
- [ ] DDL sync path understood for schema changes

## Related

- [`INSTALL.md`](INSTALL.md) — full install
- [`SECURITY.md`](SECURITY.md) — reporting + hardening
- [`README.md`](README.md) — product overview
