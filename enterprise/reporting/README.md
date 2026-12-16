# Hourly reporting completeness

An enrolled reporting database can publish a seal for a complete UTC hour, including an hour with zero events. The receiver reconciles the seal against ordinary reporting rows. The totals are the initial gateway `succeeded` counts, grouped by the reporting minute sent to `/metrics`. A reporting minute is assigned when the transaction writes its metrics. Event timestamps in the original payload do not determine that minute.

The sender is disabled by default.

## Prerequisites

Verify the entire reporting path for each workspace before approving a finite UTC enrollment. All contributors must use one stable logical PostgreSQL database and one receiver region for the whole interval. The `reports` table, `gw_journal`, and its `gw_jobs_*` and `gw_job_status_*` datasets must be in the same schema, first on the application's search path. The guard follows gateway dataset creation and compaction through `gw_journal`. Verify that every gateway contributor uses the full reporting meter, enables the new source path, has access to the current source definitions, and uses the one-minute sender. Include all contributing namespace and instance ID pairs in the enrollment. Approve the same emitter ID, workspace, region and bounds independently on the receiver, with a dedicated bearer credential.

Enable reporting and its database syncer. Keep `REPORTING_WH_ACTIONS_ONLY` and `PartitionMigration.enabled` disabled and `Reporting.aggregationIntervalMinutes` at `1`. Set the following on every reporting process that contributes to the enrolled database.

| Setting | Value |
| --- | --- |
| `Reporting.hourlyCompleteness.enabled` | `true` |
| `Reporting.hourlyCompleteness.emitterId` | Stable logical database ID approved by the receiver |
| `Reporting.hourlyCompleteness.region` | Receiver region |
| `Reporting.hourlyCompleteness.bearerToken` | Secret dedicated to this emitter |
| `REPORTING_URL` | Same regional HTTPS service for ordinary metrics and seals |

Apply the reporting migrations and finish the contributor rollout before the grant starts. Once JobsDB has initialized its datasets, pause gateway writes and dataset maintenance for the guard installation. Run the following from the application schema as an operator who can create and drop triggers on the reports and gateway tables and write the reporting tables. Application writers and dataset maintenance need access to the guard functions and the tables they use.

```sql
BEGIN;
INSERT INTO reporting_hourly_source (emitter_id, region)
VALUES ('emitter-example', 'region-example');
SELECT reporting_hourly_install_gateway_guard() AS earliest_start_minute;
COMMIT;

SELECT reporting_hourly_gateway_guard_valid();
```

The installer returns the first eligible UTC hour as minutes since the Unix epoch. Confirm the guard is valid before resuming writes. The application relies on the operator to record the independently approved interval. Choose an hour boundary at or after the installer result that is still in the future at enrollment. For each contributor, use `<namespace>/<instance ID>` with the same values as its ordinary reports. Pods in the same contributor group can share a pair.

```sql
WITH approved_interval AS (
    SELECT extract(epoch FROM TIMESTAMPTZ '2030-04-20 09:00:00Z')::bigint / 60 AS first_minute,
           extract(epoch FROM TIMESTAMPTZ '2030-04-21 09:00:00Z')::bigint / 60 AS end_minute
)
INSERT INTO reporting_hourly_enrollment
    (workspace_id, start_minute, end_minute, next_minute, contributors)
SELECT 'workspace-example', first_minute, end_minute, first_minute, ARRAY['namespace-example/instance-example']
FROM approved_interval;
```

Restart the syncers after provisioning so they pick up the enrollment. The receiver may accept two credentials for an emitter during rotation. Preserve the source ID and database with its delivery, point and outbox tables across restarts and credential rotation. A database replacement must use a separately approved identity and a disjoint interval. Extend the end of a healthy enrollment before it expires, after confirming continuous coverage and extending the corresponding receiver grant. The database preserves the enrollment's original workspace, start, and contributors. After expiry, reconcile any outstanding hours and provision a new independently approved future interval with a disjoint start.

An enrolled database can detect an unexpected contributor, an unclassified source, and out-of-band changes to recorded reporting inputs. A gateway success on the same database leaves a transaction witness. A missing compatible report or an unknown workspace turns the affected hour into a gap. The sender checks the journal and dataset guards before staging or claiming a seal. The partition-migration setting, gateway migration buffer, or a committed `migrated` gateway status makes the database ineligible to seal. The sender retains migration evidence across restarts and resumes only ordinary delivery and known gap revisions.

## Delivery and recovery

A database fence serializes closure against writers, including those on other processes. The sender durably freezes the membership of an ordinary reporting batch and deletes only those rows after successful delivery. A failed delivery keeps the batch available for retry. The completeness worker durably queues each ready seal or gap and schedules its next attempt before sending. An independent worker delivers ordinary metrics while a completeness request is in flight. A retry sends the stored bytes for the same revision. A late change invalidates the original assertion and produces a higher gap revision.

The worker automatically retries rejected requests and temporary reconciliation results. Inspect `reporting_hourly_outbox` for pending requests and its `last_error` for a receiver status or reason. A 400 requires checking the payload and receiver capability. A 403 requires checking the credential and approved coverage. A 409 requires checking for conflicting source ownership or a stale revision. Keep the stored payload and revision while diagnosing the failure. After correcting the cause, the worker retries on its own. A raw-data retention mismatch needs receiver-side historical reconciliation. Preserve pending outbox rows, stage membership, and accumulated points during recovery. A gap should stay unavailable until corrected inputs and their delivery are independently reconciled.

If guard validity is lost or the topology, meter, or receiver changes, stop completeness publication and have the receiver withdraw the affected coverage, including any seals already acknowledged or in flight. Inspect `reporting_hourly_gateway_guard_valid()` and the gateway journal to identify when coverage became uncertain. Preserve the points and outbox for reconciliation. To repair a guard on a still-eligible database, remove the revoked local enrollment rows and repeat the installation with writers paused. Resume under a new approved future interval from the installer result. After partition migration, a replacement requires a separately approved single-database source. Treat the affected historical hours as unavailable pending separate reconciliation.

Run the local tests with Docker and PostgreSQL available.

```sh
go test ./enterprise/reporting/... -run '^TestHourlyReporting' -count=1
```

For the optional receiver test, configure a local receiving service with `emitter-a`, `workspace-a`, and region `us`. Grant two consecutive, recently completed UTC hours, then set `HOURLY_RECEIVER_START` to the first hour in RFC 3339, and supply the local URL and test credentials through `HOURLY_RECEIVER_URL`, `HOURLY_RECEIVER_TOKEN`, `HOURLY_RECEIVER_BASIC_USER` and `HOURLY_RECEIVER_BASIC_PASSWORD`. Run `go test ./enterprise/reporting -run '^TestHourlyReportingReceiver$' -count=1`.
