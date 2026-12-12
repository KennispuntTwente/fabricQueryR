# Schedule execution evidence

Set `FABRIC_TEST_REQUIRED_FEATURES=nonutc-schedules` and run
`integration-fabric-jobs-schedules-nonutc` to require a Daily notebook schedule to
fire with a unique marker at the intended UTC instant. The test uses the Windows
zone `W. Europe Standard Time`, a clock time derived independently using
`Europe/Amsterdam`, and schedule boundaries in local time. It allows ten minutes of service
start delay and twenty minutes for completion, then deletes its schedule.
The request follows Microsoft's
[schedule contract](https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/create-item-schedule).

Earlier attempts sent UTC clock times for the boundaries. Fabric interpreted
them in the schedule's time zone, placing the requested Amsterdam run outside
the active window. The test checks the actual run time and notebook result.

The same file checks a disabled Spark job schedule through create, list, update,
and delete without requiring the timing feature. Existing jobs tests cover
Notebook and Pipeline schedule routes and UTC Cron firing.

## Additional workload routes

Set `FABRIC_TEST_REQUIRED_FEATURES=workload-schedules` and supply
`FABRIC_TEST_WORKLOAD_SCHEDULES_JSON` with these entries:

```json
{
  "dataflow-execute": {"workspace": "<guid>", "id": "<Dataflow guid>"},
  "dataflow-publish": {"workspace": "<guid>", "id": "<Dataflow guid>"},
  "lakehouse-mlv": {
    "workspace": "<guid>", "id": "<Lakehouse guid>",
    "execution_data": {"mlvExecutionDefinitionId": "<definition guid>"}
  },
  "dbt": {"workspace": "<guid>", "id": "<DataBuildToolJob guid>"}
}
```

Run `integration-fabric-jobs-schedule-workloads`. Each case creates a disabled
Daily schedule, lists it, changes its clock time, and deletes it. Supply any
additional execution data required by the configured workload. These tests do
not execute or publish the Dataflow, refresh materialized views, or run dbt.
Missing entries fail a required run and are explicit skips otherwise. Use
dedicated test items that the runner can schedule.
