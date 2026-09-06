# TRE-45 Silver → Store/Area/Cohort Baseline Smoke — Implementation Plan

## Goal

Use the Historical Silver Facts produced by TRE-43 to calculate Store / Area / Cohort historical baselines once, verify the Gold row shape and provenance required by the Cold Start Resolver, and leave reusable SQL/logic for TRE-31 Periodic Batch.

This is a smoke slice, not the final scheduled Gold pipeline.

```text
Historical Silver Facts
        +
Reference Snapshot
        ↓
Store / Area / Cohort Baseline
        ↓
Smoke validation
        ↓
TRE-31 reusable Gold logic
```

## Current repository findings

### Available foundation

- `application-batch` already reuses the realtime lake bucket.
- Glue Catalog database and Athena WorkGroup already exist.
- Silver Iceberg Facts already exist under the shared lake catalog.
- `fact_order_item` contains `store_id`, `menu_id`, `quantity`, `unit_price`, `occurred_at`, and lineage.
- `fact_inventory_movement` contains `store_id`, `ingredient_id`, `movement_type`, `quantity_delta`, `occurred_at`, and lineage.
- All current Silver Facts use Iceberg `day(occurred_at)` hidden partitioning.
- Batch IAM already allows `gold/*` read/write.

### Missing pieces for TRE-45

- No Gold baseline tables/runner/SQL are implemented yet.
- No Reference Snapshot exporter or `reference/*` batch permission is implemented yet.
- `docs/data-platform-canonical-schemas.md` and `docs/data-product-serving-contract.md`, referenced by Linear/GitHub TRE-45, do not currently exist on `main`.
- The current concrete Gold contract is therefore grounded in:
  - `docs/data-processing/03-reference-and-gold.md`
  - `docs/historical-batch-smoke-runbook.md`
  - current Silver DDL
  - current PostgreSQL / generator master-data shapes
- TRE-43 is still in progress, so the final AWS smoke execution depends on a stable Historical Silver input.

## Scope

### In scope

1. Prepare the minimum Reference Snapshot needed for Gold smoke.
2. Define deterministic Cohort bucket rules.
3. Implement reusable baseline SQL/transform logic.
4. Generate and validate six Gold baseline datasets.
5. Validate STORE → AREA → COHORT fallback candidate availability.
6. Verify repeated execution does not double aggregate.
7. Document the smoke execution and evidence.

### Out of scope

- Decision Resolver implementation.
- Forecast/Risk/Reorder logic.
- EventBridge scheduling for Gold.
- Full TRE-31 production orchestration.
- ML similarity/cohort clustering.
- Versioned reference dimensions (`valid_from` / `valid_to`).
- Gold release-management layer.

## Inputs

### Silver

Menu baseline:

```text
fact_order_item
```

Ingredient baseline:

```text
fact_inventory_movement
WHERE movement_type = 'CONSUMPTION'
```

For Historical smoke validation, queries must explicitly scope the intended historical input using current lineage (`source`, `run_id`) rather than unintentionally mixing backend rows into the Historical baseline.

### Reference

Minimum required relationships:

```text
store
- store_id
- area_id
- store_size
- seat_count

area
- area_id
- commercial_type
```

Current concrete master-data fields already exist in generator/PostgreSQL:

```text
stores.json / stores table
- store_id
- area_id
- store_size
- seat_count

areas.json / areas table
- area_id
- commercial_type
```

Menu/ingredient reference may be included for contract validation, but the baseline aggregation itself mainly requires fact entity IDs plus store/area/cohort attributes.

## Reference Snapshot plan

Do not make Gold repeatedly query operational PostgreSQL.

For the smoke, create the minimum S3 Reference datasets required by TRE-45:

```text
reference/store/
reference/area/
```

Prefer Parquet for Athena reuse. The exporter should read current PostgreSQL Master and create one internally consistent smoke snapshot.

MVP assumption from the existing docs remains unchanged: master data does not change during the Historical simulation period.

Required infra alignment:

- add `reference/*` to batch S3 list/read/write policy as needed;
- do not create a second lake bucket;
- keep Reference physically separate from `bootstrap-snapshots/`, because the latter is operational state and is not the Gold dimension input.

If a PostgreSQL exporter would make TRE-45 disproportionately large, a minimal one-shot reference materializer may be used, but it must consume the same canonical master shape and must not introduce synthetic fields that are absent from current master data.

## Cohort v1

Cohort key:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
```

Current `store_size` is already categorical (`small`, `medium`, ...), so do not invent another numerical size field solely for this issue.

For v1, `store_size_bucket` should deterministically map from the existing `store_size` value.

`seat_count_bucket` boundaries must be explicit constants and tested. Proposed initial smoke boundaries:

```text
0-20   → 00_20
21-40  → 21_40
41-60  → 41_60
61+    → 61_plus
```

These boundaries are PROPOSED until verified against current seed/master distributions. If the data distribution makes a bucket empty or unusable for the required Cohort fallback smoke, adjust the boundaries deliberately and document the final constants.

## Gold datasets

### Ingredient

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline
```

### Menu

```text
store_menu_sales_baseline
area_menu_sales_baseline
cohort_menu_sales_baseline
```

## Grains

Store ingredient:

```text
store_id + ingredient_id + day_of_week + hour_of_day
```

Area ingredient:

```text
area_id + ingredient_id + day_of_week + hour_of_day
```

Cohort ingredient:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
+ ingredient_id
+ day_of_week
+ hour_of_day
```

Store menu:

```text
store_id + menu_id + day_of_week + hour_of_day
```

Area menu:

```text
area_id + menu_id + day_of_week + hour_of_day
```

Cohort menu:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
+ menu_id
+ day_of_week
+ hour_of_day
```

## Metrics

### Canonical MVP metric

To align TRE-45 with the Decision Service contract, expose a single canonical consumption/sales rate field to downstream logic:

```text
baseline_rate
```

For ingredient datasets:

```text
baseline_rate = average consumption quantity per hour
```

For menu datasets:

```text
baseline_rate = average sold quantity per hour
```

Do not require `avg`, `p50`, `p90`, `stddev` for TRE-45.

The existing documentation uses descriptive names such as `avg_consumption_quantity_per_hour` and `avg_quantity_sold_per_hour`. During implementation, either:

1. make `baseline_rate` the persisted canonical field and update the documentation accordingly, or
2. retain a descriptive metric internally and expose an explicit `baseline_rate` projection/alias.

Do not silently maintain two competing canonical fields.

### Provenance / quality metadata

Every baseline row must include:

```text
baseline_sample_days
baseline_observation_count
baseline_updated_at
processing_run_id
```

Definitions must be fixed before writing SQL:

- `baseline_sample_days`: distinct business dates contributing to the final grain.
- `baseline_observation_count`: number of source observations contributing to the aggregate. For menu baseline, use contributing `fact_order_item` rows unless a different definition is explicitly documented. For ingredient baseline, use contributing `CONSUMPTION` movement rows.
- `baseline_updated_at`: calculation timestamp.
- `processing_run_id`: this Gold smoke execution lineage.

## Aggregation strategy

Avoid bias caused by treating only hours with activity as the complete historical denominator.

For TRE-45, explicitly decide whether `baseline_rate` means:

```text
A. mean quantity among observed events in the slot
```

or

```text
B. mean hourly quantity across historical days, including zero-activity days
```

The intended meaning in `03-reference-and-gold.md` is historical quantity per hour for the weekday/hour slot, so option B is preferred for Decision baseline semantics.

Implementation should therefore aggregate to a daily slot first, then average daily slot totals across the historical sample window. If zero-activity days are part of the expected history, generate the required store/date/hour frame or otherwise account for zeros explicitly.

Do not implement a naive `AVG(quantity_delta)` over event rows; that would measure average event size rather than hourly consumption rate.

## Proposed SQL/logic phases

### Phase 1 — Historical source scope

Create a stable query parameter contract:

```text
historical_run_id
processing_run_id
```

Only Historical Silver for the intended run participates in the smoke:

```text
source = 'historical-generator'
AND run_id = :historical_run_id
```

### Phase 2 — Hourly base facts

Menu:

```text
store_id
menu_id
business_date
day_of_week
hour_of_day
SUM(quantity) AS hourly_quantity
SUM(quantity * unit_price) AS hourly_sales_amount
COUNT(DISTINCT order_id) AS hourly_order_count
```

Ingredient:

```text
store_id
ingredient_id
business_date
day_of_week
hour_of_day
SUM(-quantity_delta) AS hourly_consumption_quantity
```

Use only `movement_type='CONSUMPTION'` for ingredient baseline.

### Phase 3 — Reference enrichment

Join hourly facts with Reference Store/Area to add:

```text
area_id
commercial_type
store_size_bucket
seat_count_bucket
```

Fail smoke validation when a fact `store_id` cannot be resolved to required Reference attributes.

### Phase 4 — Store baseline

Aggregate daily/hourly values to Store grain and calculate:

```text
baseline_rate
baseline_sample_days
baseline_observation_count
baseline_updated_at
processing_run_id
```

### Phase 5 — Area baseline

Aggregate the enriched hourly facts across stores by Area grain.

Do not average already-averaged Store baseline rows unless mathematically justified; aggregate from the enriched hourly base to avoid weighting errors.

### Phase 6 — Cohort baseline

Aggregate the same enriched hourly base by Cohort grain.

Again, do not derive Cohort by averaging Store baseline rows unless weighting is explicitly correct.

## Persistence strategy for smoke

TRE-45 is a one-time smoke and TRE-31 owns the final production periodic batch.

Preferred order:

1. implement SQL/transform as reusable files/modules;
2. run them manually through the existing Athena WorkGroup or a minimal runner;
3. materialize results under `gold/<dataset>/` in a form that can be queried repeatedly;
4. only introduce full production orchestration when required by TRE-31.

For Gold table format, prefer Iceberg if the existing Terraform/Glue pattern can be reused without significant smoke-only complexity. If CTAS/Parquet is materially simpler for the one-time validation, use it only when the resulting SQL/logic can be reused by TRE-31 and the limitation is documented.

Do not add EventBridge scheduling in TRE-45.

## Idempotency

The same Historical input and `processing_run_id` must not create double-counted Gold rows.

Acceptable smoke strategies include:

- deterministic replace/overwrite of the smoke output dataset;
- idempotent Iceberg merge/replace at the final Gold grain;
- create candidate result then atomically replace the intended Gold scope.

Do not use append-only writes for a rerunnable baseline smoke unless the consumer query explicitly selects one run and that behavior is documented.

No Gold `release_id` layer should be introduced in TRE-45.

## Validation plan

### Structural

For all six datasets:

- no duplicate final grain;
- `baseline_rate >= 0`;
- `baseline_sample_days > 0`;
- `baseline_observation_count > 0`;
- `processing_run_id` populated;
- no unresolved Reference join keys.

### Source mapping

Ingredient:

- only `CONSUMPTION` movements are used;
- receipt rows never contribute;
- `-quantity_delta` yields positive consumption.

Menu:

- quantity totals reconcile with the selected Historical `fact_order_item` input.

### Fallback candidate smoke

Case A — Store history sufficient:

```text
STORE candidate exists
```

Case B — target store lacks sufficient history but Area peers exist:

```text
STORE insufficient/missing
AREA candidate exists
```

Case C — Area is insufficient/missing but same Cohort peers exist:

```text
STORE insufficient/missing
AREA insufficient/missing
COHORT candidate exists
```

Case D — no baseline candidate:

```text
REALTIME_ONLY would be selected by TRE-39/TRE-38
```

TRE-45 does not implement the resolver. It only proves that the candidate rows required by the resolver can be materialized and queried.

### Rerun

Execute the same smoke input twice and verify:

```text
same final grain count
same baseline values for deterministic input
no duplicated rows
```

## Expected implementation locations

Final paths can be adjusted to existing conventions, but expected changes are:

```text
infra/stacks/application-batch/
- Gold catalog/table definitions if needed
- Reference S3 IAM permission

infra/modules/compute/ or a new minimal batch runner location
- Reference snapshot materializer if required
- Gold smoke runner only if Athena SQL alone is insufficient

sql/ or an equivalent batch SQL directory
- shared hourly base queries
- store baseline query
- area baseline query
- cohort baseline query
- validation queries

docs/historical-batch-smoke-runbook.md
- exact TRE-45 execution procedure

docs/data-processing/03-reference-and-gold.md
- only contract clarifications proven during smoke
```

Avoid placing TRE-45-specific business logic inside the existing Silver ETL Lambda.

## Implementation order

1. **Confirm TRE-43 input**
   - verify target Historical `run_id` is complete and Silver source/run counts are stable.

2. **Reference smoke foundation**
   - materialize Store/Area reference data;
   - add only required `reference/*` permissions;
   - validate 100% `store_id` coverage.

3. **Cohort constants**
   - inspect current Store distribution;
   - finalize `store_size_bucket` mapping and `seat_count_bucket` boundaries;
   - add tests/SQL assertions.

4. **Ingredient Store baseline first**
   - implement hourly base;
   - validate rate semantics and metadata;
   - this is the smallest end-to-end vertical slice.

5. **Ingredient Area/Cohort**
   - reuse the same enriched hourly base;
   - validate fallback candidates.

6. **Menu Store/Area/Cohort**
   - reuse the same aggregation framework;
   - add menu-specific quantity/order/sales calculations where useful, while keeping `baseline_rate` canonical.

7. **Persistence + rerun idempotency**
   - persist six outputs;
   - execute same input twice;
   - prove no double aggregation.

8. **Cold-start candidate smoke**
   - execute Cases A-D as query fixtures/evidence;
   - do not implement TRE-39 resolver.

9. **Documentation alignment**
   - update runbook with exact commands/query order and observed counts;
   - reconcile stale Linear/GitHub references to missing SoT files instead of inventing those contracts silently.

10. **TRE-31 handoff**
   - identify which SQL/runner pieces can move unchanged into the production Periodic Batch workflow.

## Definition of Done

- [ ] Reference Store/Area data is queryable from the batch lake path.
- [ ] Historical Silver input is explicitly scoped by `source/run_id`.
- [ ] Store ingredient baseline generated.
- [ ] Area ingredient baseline generated.
- [ ] Cohort ingredient baseline generated.
- [ ] Store menu baseline generated.
- [ ] Area menu baseline generated.
- [ ] Cohort menu baseline generated.
- [ ] All six datasets have unique documented grain.
- [ ] `baseline_rate` semantics are explicit and tested.
- [ ] `baseline_sample_days` and `baseline_observation_count` are populated with documented definitions.
- [ ] Reference joins have no unresolved Store keys for the selected smoke input.
- [ ] STORE fallback candidate exists for a store with history.
- [ ] AREA fallback candidate can be demonstrated for a store without sufficient Store history.
- [ ] COHORT fallback candidate can be demonstrated when Store/Area is insufficient.
- [ ] REALTIME_ONLY case can be demonstrated by absence of all baseline candidates.
- [ ] Same input rerun does not double aggregate.
- [ ] No Decision Resolver implementation is added.
- [ ] No Gold release-management layer is added.
- [ ] SQL/transform logic is reusable by TRE-31.

## First implementation checkpoint

Before creating all six datasets, prove this vertical slice first:

```text
Historical fact_inventory_movement
        ↓
CONSUMPTION only
        ↓
Reference Store/Area join
        ↓
Store ingredient hourly base
        ↓
store_ingredient_consumption_baseline
        ↓
count / grain / baseline_rate / metadata validation
```

If this slice does not produce mathematically correct hourly-rate semantics and complete Reference joins, stop there and fix the data contract before expanding to Area/Cohort/Menu.
