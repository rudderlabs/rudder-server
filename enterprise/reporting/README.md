# Hourly reporting completeness

An enrolled reporting database can publish a seal for a complete UTC hour, including an hour with zero events. The receiver reconciles the seal against ordinary reporting rows. The totals are the initial gateway `succeeded` counts, grouped by the reporting minute sent to `/metrics`. A reporting minute is assigned when the transaction writes its metrics. Event timestamps in the original payload do not determine that minute.

The sender is disabled by default.

## Prerequisites

Verify the entire reporting path for each workspace before approving a finite UTC enrollment. All contributors must use one stable logical PostgreSQL database and one receiver region for the whole interval. Verify that every gateway contributor uses the full reporting meter, enables the new source path, has access to the current source definitions, and uses the one-minute sender. Include all contributing namespace and instance ID pairs in the enrollment. Approve the same emitter ID, workspace, region and bounds independently on the receiver, with a dedicated bearer credential.

Enable reporting and its database syncer. Keep `REPORTING_WH_ACTIONS_ONLY` disabled and `Reporting.aggregationIntervalMinutes` at `1`. Set the following on every reporting process that contributes to the enrolled database.

| Setting | Value |
| --- | --- |
| `Reporting.hourlyCompleteness.enabled` | `true` |
| `Reporting.hourlyCompleteness.emitterId` | Stable logical database ID approved by the receiver |
| `Reporting.hourlyCompleteness.region` | Receiver region |
| `Reporting.hourlyCompleteness.bearerToken` | Secret dedicated to this emitter |
| `REPORTING_URL` | Same regional HTTPS service for ordinary metrics and seals |

Apply the reporting migrations and finish the contributor rollout before the grant starts. The application does not provision its own coverage. A database operator can record an approved, future interval as follows, substituting the approved details. For each contributor, use `<namespace>/<instance ID>` with the same values as its ordinary reports. Pods in the same contributor group can share a pair.

```sql
BEGIN;
INSERT INTO reporting_hourly_source (emitter_id, region)
VALUES ('emitter-example', 'region-example');

WITH approved_interval AS (
    SELECT extract(epoch FROM TIMESTAMPTZ '2030-04-20 09:00:00Z')::bigint / 60 AS first_minute,
           extract(epoch FROM TIMESTAMPTZ '2030-04-21 09:00:00Z')::bigint / 60 AS end_minute
)
INSERT INTO reporting_hourly_enrollment
    (workspace_id, start_minute, end_minute, next_minute, contributors)
SELECT 'workspace-example', first_minute, end_minute, first_minute, ARRAY['namespace-example/instance-example']
FROM approved_interval;
COMMIT;
```

Use the database's default `created_at` to prevent enrolling already elapsed hours. Restart the syncers after provisioning so they pick up the enrollment. The receiver may accept two credentials for an emitter during rotation. Preserve the source ID and database with its delivery, point and outbox tables across restarts and credential rotation. A database replacement must use a separately approved identity and a disjoint interval. Renew a healthy enrollment before it expires only after confirming continuous coverage and extending the corresponding receiver grant.

An enrolled database can detect an unexpected contributor on a reporting row, an unclassified source, a skipped gateway report caused by missing input, and out-of-band changes to its recorded inputs. It cannot observe traffic processed on a different database or a reporter that was never enabled. Revoke receiver coverage and record gaps when contributors leave the approved topology or coverage becomes uncertain. Stop publication before changing topology, meter, or receiver.

## Delivery and recovery

A database fence serializes closure against writers, including those on other processes. The sender durably freezes the membership of an ordinary reporting batch and deletes only those rows after successful delivery. A failed delivery keeps the batch available for retry. It writes each ready seal or gap to the outbox before sending it. A retry sends the stored bytes for the same revision. A late change invalidates the original assertion and produces a higher gap revision.

The worker automatically retries rejected requests and temporary reconciliation results. Inspect `reporting_hourly_outbox` for pending requests and its `last_error` for a receiver status or reason. A 400 requires checking the payload and receiver capability. A 403 requires checking the credential and approved coverage. A 409 requires checking for conflicting source ownership or a stale revision. Keep the stored payload and revision while diagnosing the failure. After correcting the cause, the worker retries on its own. A raw-data retention mismatch needs receiver-side historical reconciliation. Preserve pending outbox rows, stage membership, and accumulated points during recovery. A gap should stay unavailable until corrected inputs and their delivery are independently reconciled.

Run the local tests with Docker and PostgreSQL available.

```sh
go test ./enterprise/reporting/... -run '^TestHourlyReporting' -count=1
```

For the optional receiver test, configure a local receiving service with `emitter-a`, `workspace-a`, and region `us`. Grant two consecutive, recently completed UTC hours, then set `HOURLY_RECEIVER_START` to the first hour in RFC 3339, and supply the local URL and test credentials through `HOURLY_RECEIVER_URL`, `HOURLY_RECEIVER_TOKEN`, `HOURLY_RECEIVER_BASIC_USER` and `HOURLY_RECEIVER_BASIC_PASSWORD`. Run `go test ./enterprise/reporting -run '^TestHourlyReportingReceiver$' -count=1`.
