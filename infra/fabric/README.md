# Fabric integration sandbox

This directory contains the real-service test fixtures for 'fabricQueryR'.
The integration workflow reuses two dedicated workspaces and pauses the existing
F2 after testing. Fabric REST APIs create missing infrastructure, `fabric-cicd`
publishes changed definitions, and revision markers in OneLake determine whether
fixture data needs seeding. Ordinary package changes do not rebuild or reseed
the workspaces. The developer and Shiny playground workspaces remain separate.

See [the persistence and cost analysis](../../tools/fabric-sandbox/PERSISTENT-CI.md)
for the lifecycle, safeguards and validation limits. Terraform remains available
for explicitly managed local resources; the integration and interactive sandbox
workflows use persistent Fabric resources without ephemeral Terraform state.

## Prerequisites

- Terraform 1.11 or newer
- `uv`
- Microsoft ODBC Driver 18 and the ADBC Driver Foundry `mssql` driver
- Azure CLI authenticated to the target tenant
- A Fabric capacity ID
- A capacity/region that supports Warehouse, Warehouse snapshot preview, and
  SQL Database items
- A capacity/region and tenant configuration that supports open mirroring
- A capacity/region that supports Eventhouse and KQL Database items
- A capacity/region that supports API for GraphQL items
- A capacity/region that supports Fabric Spark Runtime 1.3; the Runtime 2.0 GA
  lane additionally requires Fabric Spark Runtime 2.0
- Tenant settings that permit the executing identity to use Fabric APIs and create
  workspaces
- Power BI tenant settings that permit service principals to use Power BI APIs
  and execute semantic-model queries
- Capacity permissions that allow the identity to assign the workspace

For local development, authenticate with `az login --tenant <tenant-id>`. CI provisioning uses Microsoft Entra workload identity federation and
`azure/login`; the R authentication tests use the application secret described
below.

## Optional Terraform lifecycle

Create a local variables file from `terraform/terraform.tfvars.example`.

Configure `FABRIC_TEST_AUTH_TENANT_ID`, `FABRIC_TEST_AUTH_CLIENT_ID`, and
`FABRIC_TEST_AUTH_CLIENT_SECRET` in the R process environment (for example, via
your local `.Renviron`). The application needs access to the test workspace;
these credentials authenticate the R tests separately from the Azure CLI login
used for provisioning.

Then run:

```bash
export FABRIC_SPARK_RUNTIME_LANE="${FABRIC_SPARK_RUNTIME_LANE:-core}"
export FABRIC_SPARK_RUNTIME_VERSION="${FABRIC_SPARK_RUNTIME_VERSION:-1.3}"

terraform -chdir=infra/fabric/terraform init
terraform -chdir=infra/fabric/terraform apply -parallelism=4

export FABRIC_WORKSPACE_ID="$(terraform -chdir=infra/fabric/terraform output -raw workspace_id)"
export FABRIC_WORKSPACE_NAME="$(terraform -chdir=infra/fabric/terraform output -raw workspace_name)"
export FABRIC_LAKEHOUSE_ID="$(terraform -chdir=infra/fabric/terraform output -raw lakehouse_id)"
export FABRIC_NON_SCHEMA_LAKEHOUSE_ID="$(terraform -chdir=infra/fabric/terraform output -raw non_schema_lakehouse_id)"
export FABRIC_WAREHOUSE_ID="$(terraform -chdir=infra/fabric/terraform output -raw warehouse_id)"
export FABRIC_WAREHOUSE_SNAPSHOT_ID="$(terraform -chdir=infra/fabric/terraform output -raw warehouse_snapshot_id)"
export FABRIC_SQL_DATABASE_ID="$(terraform -chdir=infra/fabric/terraform output -raw sql_database_id)"
export FABRIC_MIRRORED_DATABASE_ID="$(terraform -chdir=infra/fabric/terraform output -raw mirrored_database_id)"
export FABRIC_EVENTHOUSE_ID="$(terraform -chdir=infra/fabric/terraform output -raw eventhouse_id)"
export FABRIC_KQL_DATABASE_ID="$(terraform -chdir=infra/fabric/terraform output -raw kql_database_id)"
export FABRIC_GRAPHQL_API_ID="$(terraform -chdir=infra/fabric/terraform output -raw graphql_api_id)"

uv --directory tools/fabric-sandbox sync --locked
uv --directory tools/fabric-sandbox run pytest
uv --directory tools/fabric-sandbox run fabric-sandbox doctor
uv --directory tools/fabric-sandbox run fabric-sandbox deploy
uv --directory tools/fabric-sandbox run fabric-sandbox seed
terraform -chdir=infra/fabric/terraform apply -auto-approve -input=false \
  -replace=fabric_warehouse_snapshot.test
export FABRIC_WAREHOUSE_SNAPSHOT_ID="$(terraform -chdir=infra/fabric/terraform output -raw warehouse_snapshot_id)"
uv --directory tools/fabric-sandbox run fabric-sandbox discover

# Install the external ADBC driver once per test machine.
uvx dbc==0.3.0 install "mssql>=1.5,<2"

export FABRIC_INTEGRATION_REQUIRED=true
export FABRIC_TEST_REFRESHABLE_AUTH=true
Rscript -e 'source("tools/fabric-sandbox/ci-integration.R"); run_fabric_ci_integration(filter = "integration-fabric")'
```

Both the sandbox command and the R test helper resolve
`.fabric-test-manifest.json` at the repository root by default, even though
'testthat' runs tests from a nested working directory. Set
`FABRIC_TEST_MANIFEST` only to override that shared location.
Before running the seed notebook, the sandbox sets the dedicated workspace to
the selected runtime lane. The default `core` lane uses Fabric Runtime 1.3.
The `runtime2` lane uses the latest GA Fabric Runtime 2.0 for V2 checkpoints,
stable type widening, Variant, and other advanced Delta coverage. Select that
lane by setting both `FABRIC_SPARK_RUNTIME_LANE=runtime2` and
`FABRIC_SPARK_RUNTIME_VERSION=2.0`; mismatched values fail configuration. The
older `preview` lane name remains accepted as a compatibility alias for
existing automation.
Seeding also fails instead of replacing a named workspace default Environment.
The observed Spark and Delta build versions are stored in the manifest and
included in the fixture revision, so a changed hosted runtime cannot silently
reuse fixtures created by a different build.

The Delta seed matrix includes classic and V2 checkpoints, checkpoint
sidecars, sparse/dense/checkpoint deletion vectors, name- and ID-mapped nested
struct/array/map values across renames and drops, top-level and nested type
widening, `void`, exact scalar values, date/boolean/integer/decimal/timestamp/
timestamp-NTZ/binary/null partitions, a shallow clone, and Variant files written
before and after shredding is enabled. A row-tracking table is updated and
deleted after creation; Spark verifies its hidden row IDs/commit versions, while
the R reader is checked against the remaining complete logical rows. The R
integration suite assigns every
fixture an explicit disposition: representative tables have static exact-value
assertions, supported protocol features are compared with Spark-materialized
neutral references (including deep Arrow equality), unsupported tables assert
specific errors, and their neutral references are fully scanned. Spark also
publishes an independent, schema-aware canonical oracle for every logical row
of the supported protocol-feature tables; the R suite compares complete scalar
and nested values rather than only row counts and keys.

The default sandbox deliberately does not create tenant-specific OneLake
RLS/CLS role assignments or a workspace private link and private DNS path. Its
live access boundary covers an unrestricted storage token and an invalid-token
denial through the global endpoint. Regional/private host construction is unit
tested, but security-policy enforcement and private-network connectivity must
be validated by deployments that configure those tenant and network resources.

For an intentionally disposable Terraform sandbox, remove it when finished.
Keep persistent sandbox data between test runs and pause its capacity separately.
Deleting a workspace does not pause the capacity:

```bash
terraform -chdir=infra/fabric/terraform destroy
```

The generated `.fabric-test-manifest.json`, Terraform state, plans, variables, and
Python virtual environment are ignored by Git. Do not commit access tokens or live
tenant/item identifiers.

## GitHub Actions configuration

Create a protected GitHub environment named `fabric-integration` and define these
environment or repository variables:

| Variable | Purpose |
| --- | --- |
| `AZURE_CLIENT_ID` | Entra application/client ID with a GitHub OIDC federated credential |
| `AZURE_TENANT_ID` | Fabric tenant ID |
| `AZURE_SUBSCRIPTION_ID` | Azure subscription used by `azure/login` |
| `FABRIC_CAPACITY_ID__PAID` | Existing F2 Fabric capacity GUID used by integration and Shiny sessions |
| `FABRIC_F2_RESOURCE_GROUP` | Azure resource group; defaults to `fabric-rg` |
| `FABRIC_F2_NAME` | Existing F2 resource name; defaults to `rpackagecap` |
| `FABRIC_CAPACITY_ID` | Capacity for the separate manual Terraform development sandbox |

The workflow requests `id-token: write`, logs in with `azure/login`, and uses the
resulting Azure CLI session for Fabric APIs and `fabric-cicd`. The Entra application
must be permitted by the Fabric tenant settings, be allowed to create workspaces,
and have sufficient access to assign the configured capacity. The sandbox itself
does not require a client secret for provisioning.

To exercise the 'fabricQueryR' package's own 'AzureAuth' token-acquisition path
in addition to the service tests that use short-lived Azure CLI tokens, define the protected
environment secret `FABRIC_TEST_AUTH_CLIENT_SECRET`. The smoke test
uses it with `AZURE_TENANT_ID` and `AZURE_CLIENT_ID` in a client-credentials
flow, disables the 'AzureAuth' token cache, and verifies that the application can
discover the integration workspace. Required CI fails when the secret is absent;
optional local runs skip only this authentication smoke test. Use a dedicated,
short-lived test secret; the federated workflow login remains responsible for
sandbox provisioning.

Live tests are manual by default. Pushes and pull requests run the sandbox
tooling checks; the regular R package workflows also remain automatic. Dispatch
**Fabric integration** with `action=test` to activate paid F2 for a bounded test
session. Select `master` in the workflow UI or use `--ref master`:

```bash
gh workflow run integration-fabric.yaml --ref master \
  -f action=test -f lane=all
```

The `core` lane uses Runtime 1.3 for authentication/discovery, KQL/GraphQL, SQL,
Livy, item jobs, Power BI and core Delta compatibility. `preview` is the retained
identifier for Runtime 2.0 GA OneLake/Delta and Livy coverage. Choose `lane=core`
or `lane=preview` for a focused session; `all` keeps both existing test matrices.
The workspaces are named `fabricqueryr-integration-<repository-hash>-<lane>` and
have exact repository/lane ownership markers. A changed creation configuration
fails with an explicit migration message instead of destroying an existing item.

Preparation deletes interrupted test schedules and stops remaining jobs and
Livy sessions before resetting scratch data. It removes temporary notebooks,
test shortcuts/staged files, temporary SQL/KQL tables and the GraphQL mutation
sentinel; it empties the ingestion test table. Disposable Lakehouse load-test
tables are removed with all their Delta data and log files, then recreated by
their tests. Baseline fixture tables, their Delta history and unchanged
definitions remain intact. Data seeding runs only for a
missing/incomplete/stale lane fixture contract, a missing data target, or an
explicit `reseed=true`. The preview seed remains focused on OneLake; a stale
core data contract currently reseeds the full core data scope. Job-definition
changes publish separately without a data reseed. The Warehouse snapshot is
replaced after data changes, not on ordinary test runs.
On reuse after a day or longer, its timestamp is advanced in place while keeping
the snapshot ID. This keeps it within the parent Warehouse's
[retention window](https://learn.microsoft.com/en-us/fabric/data-warehouse/warehouse-snapshot)
without another data seed.

`sql_database=true` includes the optional SQL Database target. If the capacity
cannot host it, explicitly dispatch with `sql_database=false`; unexpected API
errors fail preparation instead of silently changing coverage. This does not
delete an existing database. Required feature gates still determine which
unavailable services count as a failure.

R dependencies are prepared before activation. The start job writes a one-hour
lease to the existing F2 and waits for an independent shutdown job to verify
that lease before resuming. An active Shiny session or another integration run
is rejected; retries never extend a running lease. Test processes stop before
the deadline to leave three minutes for cleanup. A final job pauses even when
tests or cleanup fail. Cancellation/runner loss is also covered by the separate
deadline job and the default-branch watchdog, which runs every six hours.
Azure/GitHub delays can postpone shutdown; the watchdog is a fallback, not a
precise cost ceiling.
Fixture preparation and Spark-heavy test jobs queue on F2 to avoid Spark
capacity throttling. Use `groups` to give slow workloads separate leases or to
rerun a failing group without repeating the rest of the suite. For example,
`lane=core, groups=discovery,sql` runs the two selected core groups. A blank
`groups` runs all the groups in `lane`.

- Core groups are `discovery`, `functions`, `kql-graphql`, `sql`, `livy`,
  `livy-hc`, `livy-hc-query`, `jobs`, `spark-job-definition`, `job-precision`,
  `job-schedules`, `job-options`, `power-bi`, and `core-delta`. Use
  `spark-job-definition` on its own to check the Spark job and the Delta table it
  writes. Run `livy-hc` and `livy-hc-query` in separate leases on F2.
- Preview groups are `onelake`, `onelake-writes` (schemas enabled),
  `onelake-writes-no-schemas`, and `preview-livy`. Run the write groups in
  separate leases if successive Spark loads exhaust F2 admission.

The existing narrow [F2 controller role](shiny-capacity-role.json) applies to
integration sessions too.

To exercise OIDC, tags, dispatch and shutdown while keeping F2 paused:

```bash
gh workflow run integration-fabric.yaml --ref master \
  -f action=check-shutdown
```

The manifests remain one-day workflow artifacts, but workspace identity and
fixture revisions live in Fabric. Losing an Actions artifact no longer loses
persistent infrastructure state. There is no scheduled workspace deletion.
For leftovers from the former temporary CI setup, `fabric-sandbox cleanup`
lists workspaces with both the `fabricqueryr-ci-` prefix and `fabricqueryr-ci;`
marker. It remains a dry run unless `--confirm` is supplied.

### Storage cleanup and budget

Cleanup runs during sessions that are already active; it never resumes F2 or
starts Spark just to reclaim storage. It verifies workspace ownership and stops
item jobs and Livy sessions before deleting any test data.

Integration preparation removes recognized temporary files, notebooks, shortcuts
and SQL/KQL tables. The final cleanup also removes disposable OneLake tables,
staging files and KQL outputs before pausing. SQL scratch is handled by the tests
and retried at the next preparation, avoiding SQL driver installation in the
shutdown runner. Final cleanup has a two-minute deadline: failures or timeouts
still lead to the pause step, and the next preparation retries leftover cleanup.

Both interactive sandboxes apply the same cleanup at `start`. This also catches
outputs left by interrupted local tests or playground sessions. Known demo
outputs (`fabricqueryr_playground_orders`, `fabricqueryr_playground_events`,
temporary demo files and SQL tables) last for the current session and are cleared
at the next start. Other manually created data is retained. Manual pause and the
shutdown timer pause immediately without waiting for storage cleanup.

The disposable Lakehouse table allowlist lives in `reset_ci.py`. Removing whole
disposable tables also removes old Parquet files and `_delta_log`; merely
overwriting their rows would retain old files. Seeded tables are excluded so
time-travel, deletion-vector and shallow-clone fixtures keep working. There is no
blanket `VACUUM` of fixtures. Shortcuts are removed through the shortcut API;
their targets are never recursively deleted. A directory containing a shortcut
is left for the next cleanup pass to allow link deletion to become visible.

Before and after preparation, and after integration cleanup, a metadata scan
reports the combined visible size of `TestLakehouse` and `TestLakehouseNoSchemas`
in the Actions summary. The default budget per workspace is 1 GiB and 20,000
file/directory entries. Historical Delta files and unknown local data count
toward the budget; shortcut targets are excluded. The scan stops early and fails
the step when either budget is exceeded, preventing further preparation/testing.
Startup failure still triggers F2 pause. Data outside the disposable allowlist
is never automatically deleted to satisfy the budget.

Set the GitHub environment/repository variables `FABRIC_SANDBOX_MAX_STORAGE_BYTES`
and `FABRIC_SANDBOX_MAX_STORAGE_ENTRIES` to positive integers to adjust these
thresholds. Local Python invocations use environment variables with those names.
These are growth checks at session boundaries, not a hard storage quota or total
Fabric billing measurement. They exclude service-managed SQL/KQL/mirrored storage,
backups and soft-deleted files. Pausing retains fixtures, and OneLake soft-delete
retention can keep deleted files billable until expiry; see
[OneLake consumption](https://learn.microsoft.com/en-us/fabric/onelake/onelake-consumption).

### Persistent interactive sandbox

The [Manage persistent Fabric sandbox](https://github.com/KennispuntTwente/fabricQueryR/actions/workflows/fabric-sandbox.yaml)
workflow has two selectors: **sandbox** and **action**. Both sandboxes use the
same paid F2 session lifecycle.

| Sandbox | Workspace | Fixtures |
| --- | --- | --- |
| `development` | `fabricqueryr-dev-dhrkoning` | Full development fixtures, jobs, Runtime 2.0 Delta matrix, Warehouse snapshot and optional SQL Database |
| `shiny` | `fabricqueryr-shiny-dhrkoning` | App fixtures for SQL, DAX, KQL, OneLake, mirrored tables and GraphQL |

| Action | Behavior for either sandbox |
| --- | --- |
| `status` (default) | Read capacity and workspace status; never resume F2 |
| `start` | Arm shutdown, resume F2, create missing items and reuse prepared fixtures; leave the sandbox available for interactive use |
| `pause` | Pause the selected sandbox's active session; retain workspaces and data |
| `check-shutdown` | Exercise the independent timer for two minutes on an already paused F2, without resuming it |

`reseed=true` refreshes fixture data during `start`. Normal starts preserve
unchanged data. An incomplete setup can be retried; it does not delete and
recreate the workspace. Development starts publish changed item definitions
independently of data seeding, using the same reconciliation engine and scratch
cleanup as CI. The optional SQL Database is omitted
only if Fabric reports its per-capacity database limit; other errors fail setup.

```sh
gh workflow run fabric-sandbox.yaml --ref master -f sandbox=development -f action=start
gh workflow run fabric-sandbox.yaml --ref master -f sandbox=development -f action=pause
gh workflow run fabric-sandbox.yaml --ref master -f sandbox=shiny -f action=start
```

Each start verifies that the independent shutdown workflow is running before
resuming F2. The deadline is one hour from arming, including preparation time.
Preparation stops with three minutes left; failed/cancelled starts attempt an
immediate pause using fresh OIDC credentials. Successful starts leave time for
interactive use. The independent timer then pauses F2, backed by the existing
watchdog running every six hours. Repeating a start never extends its deadline.

The capacity is shared. Only one development, Shiny, or integration session can
own it at a time. To switch, pause the current sandbox before starting the other.
A sandbox pause refuses to interrupt an integration session; that workflow has
its own final pause. Pausing F2 affects every workspace assigned to it.
Azure/GitHub delays can postpone shutdown, so the timers are not a billing ceiling.

The timer's `lease_id` and `guard_key` inputs live in
`fabric-capacity-shutdown.yaml`, separate from the sandbox form. It is
automatically dispatched by either sandbox and by integration tests.

The workflow grants the configured Entra user object ID the `Admin` workspace
role. A `fabricqueryr-persistent; ...` description records repository, owner,
managing workflow and creation history. Existing markers from the old development
workflow remain valid. If that owned workspace is still assigned to the old
trial capacity, start [assigns it to F2](https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/assign-to-capacity)
and keeps its ID and items. The first preparation under this workflow can seed
once to establish the fixture revision records.

Start operations share the integration concurrency group; manual pause and
shutdown timers run independently so they can interrupt startup. The Actions summary reports the
workspace, deadline, shutdown run and R launch command.

The former `rebuild` and `teardown` actions are removed from the session form.
For a data refresh, use `start` with `reseed=true`. Deliberate removal remains
available through `fabric-sandbox remove-persistent`, which checks the exact
workspace name and repository/owner/manager marker. For example, preview removal
of the development workspace locally:

```sh
uv --directory tools/fabric-sandbox run fabric-sandbox remove-persistent \
  --workspace-name fabricqueryr-dev-dhrkoning \
  --owner-id 9b7dcb13-8485-4429-8b4f-7f1f6ce6ebf5 \
  --managed-by .github/workflows/fabric-sandbox.yaml \
  --repository KennispuntTwente/fabricQueryR
```

Add `--confirm` only to delete it. The next `start` creates missing resources.
For the Shiny sandbox, substitute `fabricqueryr-shiny-dhrkoning`.

#### Run the integration suite locally as the workspace admin

From an interactive R session at the repository root:

```r
source("tools/fabric-sandbox/local-integration.R")
run_fabric_integration_tests()
```

To run one of the split feature groups while developing, pass its 'testthat'
filter. For example:

```r
run_fabric_integration_tests(filter = "integration-fabric-sql")
```

When a source-controlled item definition changed, deploy only that item to the
existing persistent workspace before running its feature group. Item selectors
are the exact `Name.Type` directory names under `infra/fabric/workspace/`:

```r
run_fabric_integration_tests(
  filter = "integration-fabric-jobs",
  deploy_items = c(
    "JobFixtures.Notebook",
    "TestPipeline.DataPipeline",
    "TestSparkJob.SparkJobDefinition"
  )
)
```

The deploy command resolves the persistent workspace and its Lakehouse IDs, so
the runner does not need local Terraform state. It can also publish a newly
added source-controlled item without rebuilding the workspace. Select all
changed dependencies together; selective deployment does not infer dependency
relationships.

Changes to `SeedFixtures.Notebook` or `infra/fabric/fixtures/` also require a
fixture refresh:

```r
run_fabric_integration_tests(
  filter = "integration-fabric-onelake",
  deploy_items = "SeedFixtures.Notebook",
  seed_fixtures = TRUE
)
```

For `integration-fabric-onelake`, the fixture refresh seeds only the Lakehouse,
Warehouse, and open mirrored database surfaces used by that manifest. It does
not wait for SQL Database, KQL, GraphQL, or Power BI fixtures, and it publishes
an independent OneLake revision marker.

When the target is `integration-fabric-jobs`, the same `seed_fixtures = TRUE`
flag uses the focused jobs fixture contract. It uploads the shared fixture
inputs, runs the Spark seed notebook, and then stops; it does not wait for SQL,
Kusto, Power BI, or open-mirroring readiness. Discovery writes a four-item
manifest for `TestLakehouse`, `JobFixtures`, `TestPipeline`, and `TestSparkJob`
using an independent jobs revision marker. This keeps an unrelated service from
blocking job development:

```r
run_fabric_integration_tests(
  filter = "integration-fabric-jobs",
  deploy_items = c(
    "SeedFixtures.Notebook",
    "JobFixtures.Notebook",
    "TestPipeline.DataPipeline",
    "TestSparkJob.SparkJobDefinition"
  ),
  seed_fixtures = TRUE
)
```

For direct CLI use, repeat `--item` for each definition. The client-secret
variables and `FABRIC_WORKSPACE_NAME` must be available to that process:

```text
uv --directory tools/fabric-sandbox run fabric-sandbox deploy \
  --item JobFixtures.Notebook \
  --item TestPipeline.DataPipeline

uv --directory tools/fabric-sandbox run fabric-sandbox seed --scope jobs
uv --directory tools/fabric-sandbox run fabric-sandbox discover --scope jobs

uv --directory tools/fabric-sandbox run fabric-sandbox seed --scope onelake
uv --directory tools/fabric-sandbox run fabric-sandbox discover --scope onelake
```

Omit `--item` only when a full source-controlled item deployment is intended.
Terraform-managed workspace resources still require the Terraform lifecycle;
selective item deployment does not modify them.

User Data Function invocation has a separate pre-published live fixture because the
current User Data Function item-management API supports delegated users but not
the service principal that provisions the disposable CI workspace. Publish
three public functions with these signatures:

```python
@udf.function()
def echoScalar(value: str) -> str:
    return value

@udf.function()
def echoStructured(label: str, values: list[int], metadata: dict) -> dict:
    return {
        "label": label,
        "values": values,
        "total": sum(values),
        "metadata": metadata,
    }

@udf.function()
def raiseValidation(value: int) -> int:
    if value == -2:
        raise RuntimeError("FABRICQUERYR_INTENTIONAL_FUNCTION_FAILURE")
    if value < 0:
        raise fn.UserThrownError(
            "value must be non-negative",
            {"value": value},
        )
    return value
```

Set `FABRIC_TEST_FUNCTION_SCALAR_URL`,
`FABRIC_TEST_FUNCTION_STRUCTURED_URL`, and `FABRIC_TEST_FUNCTION_ERROR_URL` to
their copied Public URLs, then run:

```r
run_fabric_integration_tests(filter = "integration-fabric-functions")
```

The normal local runner supplies the Power BI token. Missing function URLs skip
this externally provisioned group locally and in CI; configured URLs exercise
the dedicated live lane. The offline suite always covers disabled public access,
service and client timeouts, oversized responses, structured user errors, and
metadata/error redaction while preserving function output.

The local runner:

1. checks the R, `uv`, sandbox-tool, and filter-specific SQL dependencies;
2. reuses the tenant, client ID, and offline refresh token from a cached Fabric
   'AzureAuth' token;
3. silently obtains only the Fabric service tokens needed by the selected test
   filter, prompting through 'AzureAuth' only when the cached login cannot do
   so;
4. verifies the Fabric token identifies the configured user or application;
5. resolves the single marked `fabricqueryr-dev-dhrkoning` workspace;
6. regenerates `.fabric-test-manifest.json` from the live items needed by the
   selected filter; and
7. calls the existing
   `devtools::test(filter = "integration-fabric", stop_on_failure = TRUE)`.
   The 'AzureAuth' acquisition test uses the interactive user context locally;
   CI continues to exercise its client-credentials configuration.

Raw bearer tokens exported by the runner stay in the R process and child
discovery process only. The runner restores the previous environment variables
and token-provider option when it finishes; 'AzureAuth' continues to manage its
normal user token cache. With a configured client secret, the child sandbox
process receives the credentials only through its temporary environment so it
can refresh tokens during long Fabric notebook runs; those variables are also
restored when the runner finishes. If a matching 'AzureAuth' token is missing,
'AzureAuth' starts its normal interactive browser login. For a terminal without
a usable browser, request device-code login explicitly:

```r
run_fabric_integration_tests(
  auth_args = list(auth_type = "device_code")
)
```

When no Fabric token has ever been cached and
`FABRICQUERYR_TENANT_ID` is unset, the runner uses the persistent sandbox
tenant domain. `FABRICQUERYR_CLIENT_ID` remains optional and defaults to the
Azure CLI public client application. If multiple Fabric identities are cached,
set `FABRICQUERYR_TENANT_ID` explicitly.

If the cached token belongs to another user, the object-ID check stops before
workspace discovery. Force a fresh interactive login with:

```r
run_fabric_integration_tests(
  auth_args = list(use_cache = FALSE)
)
```

By default, the runner installs the locked ADBC `mssql` driver through `uvx`
when it is missing. Set `install_adbc_driver = FALSE` to require a preinstalled
driver instead. Microsoft ODBC Driver 18 must already be installed because its
installation is operating-system specific.

## Current fixture scope

The sandbox deploys `TestLakehouse`, `TestWarehouse`, `TestWarehouseSnapshot`,
`TestSQLDatabase`, `TestMirroredDatabase`,
`TestEventhouse`, `TestKQLDatabase`, `TestGraphQL`, `SeedFixtures`,
`JobFixtures`, `TestPipeline`, `TestSparkJob`, and a published
`TestEnvironment`, then creates a small
ephemeral Power BI semantic model through the supported push-dataset API. Its
Delta matrix includes basic, empty, partitioned, typed/null-partition,
schema-evolved, name- and ID-column-mapped, deletion-vector stress,
exact-numeric, nested, type-widened, V2-checkpoint, shallow-clone, and Variant
tables. These exercise active-file replay, partition replacement, metadata-only
rename/drop, exact BIGINT/DECIMAL boundaries, timestamp-NTZ, multiple files and
DV mutations, V2 sidecars, absolute OneLake AddFile paths, and current reader
features. The OneLake suite also reads the Warehouse Delta export, checks exact
Warehouse values, and enforces an explicit assertion disposition for every
discovered Delta fixture. The sandbox creates
matching deterministic typed SQL tables and views in the Warehouse and SQL
Database, plus an idempotent open-mirroring upsert fixture that is verified
through both OneLake Delta and the mirrored SQL endpoint. It also creates
deterministic typed Kusto query and queued-ingestion tables. The
  ingestion table has a predefined CSV mapping and consumes the staged
  `Files/fixtures/basic.csv` fixture in the live ingestion round trip.

Warehouse and open-mirroring Delta-log publication is asynchronous. Seeding
therefore polls OneLake until a log file modified after the fixture rebuild is
visible and readable before allowing integration tests to start.

After the seed table is available, the sandbox refreshes the SQL analytics
endpoint and requires a successful per-table sync status before applying the
supported GraphQL public definition. A missing or `NotRun` fixture is retried
with a clean table rebuild. It then waits briefly for the schema to become
executable. The generated manifest exposes OneLake, all three SQL surfaces,
Livy session and batch
coordinates, DAX, Eventhouse, KQL, GraphQL, pipeline, notebook, and Spark job
coordinates, plus the published Environment ID, publish state, and observed
Spark runtime. The Environment tracks the selected runtime lane and is used by
a live Livy query.
The job fixtures exercise all three job routes supported by the
package; the notebook and uploaded `livy_batch.py` additionally expose
deterministic success, failure, timeout, and cancellation modes. Required
fixtures are not capability-gated: provisioning, discovery, seeding, or
connectivity failures fail the integration job.

The SQL portion runs the ODBC and ADBC backends against the Lakehouse SQL
analytics endpoint, Warehouse, Warehouse snapshot, and SQL Database. It checks
direct 'DBI' connections and lifecycle, table metadata, discovery records, portal
connection strings, bare server/database pairs, bound parameters, typed and
null values, collected tibbles, and Arrow streams that remain consumable after
the one-shot helper closes its connection. ODBC and ADBC results are normalized
and compared for the writable SQL items. The stream checks cover both 'nanoarrow'
collection and conversion to an `arrow::RecordBatchReader`.

The OneLake portion also discovers the provisioned mirrored database and its
schemas/tables, reads the replicated Delta table directly, and verifies the
same table through the generic SQL discovery and read helpers.
