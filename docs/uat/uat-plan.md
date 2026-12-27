# UAT plan: Partner provisioning API, contract 2.0

| | |
| --- | --- |
| Requirements | [BRD-PROV-002](../brd/partner-api-v2.md) |
| Cases | [cases.yaml](cases.yaml) |
| Pilot partner | Pearl Delta Devices (`apac-pearldelta`), site SZX2 |
| Environment | Local compose stack, simulator traffic at default rate |

## 1. Objective

Show that contract 2.0 can be switched on for one partner without affecting the
others, that it closes the three gaps described in the BRD, and that it can be switched
off again without losing an accepted event.

## 2. Scope

Tested: gateway handling of the `Idempotency-Key` header, validator handling of 1.0
and 2.0 per partner, normalisation into the ledger, quarantine and replay, rollback.

Not tested here: partner-side client changes, load beyond the simulator's default
rate, retirement of 1.0.

## 3. Roles

| Role | Responsibility |
| --- | --- |
| Support analyst | Runs the cases, records results, raises defects |
| Platform engineer | Fixes defects, performs the enablement and rollback steps |
| Partner integration lead | Confirms expected results match what the partner will send |
| Product owner | Signs off |

## 4. Entry criteria

- Contract 2.0 schema merged and published in `contracts/`.
- All unit tests green.
- Stack running with no open incidents: `list_incidents` returns none.
- Pilot partner not yet enabled: `CONTRACT_V2_PARTNERS` empty.

## 5. Test approach

Cases UAT-V2-01 to 13 are defined as data in `cases.yaml` and executed by
`tests/uat/test_partner_api_v2.py` against the real validator and gateway code with a
stubbed broker. Each case names the requirement it covers, the fixture event, any
change made to it, and the expected outcome. A separate check fails the run if any
requirement in the BRD has no case or any case points at a requirement that does not exist.

```
python -m pytest tests/uat -v
```

Cases UAT-V2-14 to 17 need the running stack and are executed by hand using the
procedures below.

## 6. Traceability

| Requirement | Cases |
| --- | --- |
| BR-01 digest field | UAT-V2-01, 02, 03 |
| BR-02 coexistence | UAT-V2-04 |
| BR-03 per-partner enablement | UAT-V2-05, 06 |
| BR-04 mandatory idempotency key | UAT-V2-07, 08, 09 |
| BR-05 no duplicate on same key | UAT-V2-14 |
| BR-06 no free text | UAT-V2-10, 11 |
| BR-07 guardrail on 1.0 | UAT-V2-12 |
| BR-08 quarantine and replay | UAT-V2-15 |
| BR-09 drift still rejected | UAT-V2-13 |
| BR-10 rollback | UAT-V2-16 |
| BR-11 version visible | UAT-V2-17 |

## 7. Stack procedures

The procedures post events as the pilot partner. `scripts` below assume a shell in the
repository root with the stack up and `jq`, `curl` and Python available.

Mint a credential for SZX2 L01 and keep the gateway URL handy:

```
TOKEN=$(python -c "
from provisioning.registry import Registry
from provisioning.auth import issue_token
from pathlib import Path
r = Registry.load(Path('config/partners.yaml'))
print(issue_token(r.partner('apac-pearldelta'), 'SZX2', 'L01'))")
GW=http://localhost:8080/v1/webhooks/provisioning
```

### UAT-V2-14

Same key, two deliveries, one record.

1. Take `serial_bound_v1` from the fixtures, give it a new `event_id` and a serial not
   yet in the ledger, and save it as `/tmp/bound.json`.
2. Post it twice with the same header:
   `curl -s -X POST $GW -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: <event_id>" -d @/tmp/bound.json`
3. Expected: both calls return 200. After five seconds:

   ```sql
   SELECT outcome, replay_count FROM ledger.provisioning_audit WHERE event_id = '<event_id>';
   ```

   returns one row, `COMMITTED`, `replay_count = 1`. No `duplicate_rejected` log line
   for the serial and no `duplicate_serial` incident.

### UAT-V2-15

Quarantine and replay.

1. With the pilot partner not enabled, post `firmware_verified_v2` (new `event_id`,
   with the header). Expected: 200 from the gateway.
2. `cli/dlq-peek.sh -n 1 --partner apac-pearldelta` shows the event with
   `UNSUPPORTED_SCHEMA_VERSION`.
3. Enable the partner: set `CONTRACT_V2_PARTNERS=apac-pearldelta` in `.env`, then
   `docker compose up -d validator`.
4. `cli/replay.sh dlq --partner apac-pearldelta --error-code UNSUPPORTED_SCHEMA_VERSION --dry-run`
   reports the event passes. Run again without `--dry-run`.
5. Expected: the device row has `firmware_hash` populated and `ingest.dlq_event.replayed_at` is set.

### UAT-V2-16

Rollback.

1. With the partner enabled, post one 2.0 event and confirm it is in the ledger.
2. Remove the partner from `CONTRACT_V2_PARTNERS`, `docker compose up -d validator`.
3. Post another 2.0 event. Expected: 200 at the gateway, `UNSUPPORTED_SCHEMA_VERSION`
   in the DLQ.
4. Post a 1.0 event. Expected: accepted and in the ledger.
5. Expected: the event from step 1 is still in the ledger. `cli/reconcile.sh 10` shows
   nothing `MISSING` for the partner.

### UAT-V2-17

Version visible.

1. After UAT-V2-15, run
   `cli/es-search.sh 'event:webhook_accepted AND schema_version:"2.0"' -n 3`.
   Expected: the 2.0 events posted during UAT, with `schema_version` on each line.
2. ```sql
   SELECT schema_version, count(*) FROM ingest.webhook_receipt
    WHERE partner_id = 'apac-pearldelta' AND received_at > now() - interval '1 hour'
    GROUP BY 1;
   ```
   Expected: a row for `2.0` alongside `1.0`.

## 8. Defect handling

| Severity | Definition | Rule |
| --- | --- | --- |
| Blocker | A Must requirement fails, or an accepted event is lost | Stops UAT; fix and rerun everything |
| Major | A Should requirement fails, or an error message is misleading | Fix before pilot; rerun affected cases |
| Minor | Cosmetic, documentation | Log and schedule |

## 9. Exit criteria

- Every case passes, or has an accepted deviation recorded in the run record.
- No open Blocker or Major defects.
- No incident opened for partners other than the pilot during the run.
- Sign-off recorded in [run-record.md](run-record.md).
