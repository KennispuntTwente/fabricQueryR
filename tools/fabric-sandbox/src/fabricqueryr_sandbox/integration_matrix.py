"""Select integration groups before the workflow leases paid capacity."""

import argparse
import json


# Name, display label, testthat filter suffix, required drivers, Spark compute.
CORE = (
    ("discovery", "auth and discovery", "auth-discovery", (), False),
    ("functions", "user data functions", "functions", (), False),
    ("kql-graphql", "KQL and GraphQL", "kql-graphql", ("odbc",), False),
    ("sql", "SQL", "sql", ("odbc", "adbc"), False),
    (
        "livy", "Livy", "livy($|-(cancel|delegated|dependencies|empty-schema|languages)$)",
        (), True,
    ),
    ("livy-hc", "High-concurrency Livy", "livy-hc$", (), True),
    ("livy-hc-query", "One-off high-concurrency Livy query", "livy-hc-query$", (), True),
    ("jobs", "item jobs", "jobs$", (), True),
    (
        "spark-job-definition", "Spark job definition",
        "jobs-spark-definition$", ("delta",), True,
    ),
    ("job-precision", "notebook parameter precision", "jobs-precision$", (), True),
    ("job-schedules", "item job schedules", "jobs-schedule", (), True),
    (
        "job-options", "item job execution options",
        "jobs-(dependencies|overrides|r6-credentials)$", (), True,
    ),
    ("power-bi", "Power BI", "power-bi", (), False),
    ("core-delta", "Delta on core runtime", "runtime-compatibility", ("delta",), False),
)
PREVIEW = (
    (
        "onelake", "OneLake and Delta",
        "onelake($|-(download|endpoints|guid|null|shortcut|staging|tables))",
        ("odbc", "delta"), True,
    ),
    (
        "onelake-writes", "OneLake exact Arrow writes with schemas",
        "onelake-write-types$", ("delta",), True,
    ),
    (
        "onelake-writes-no-schemas", "OneLake exact Arrow writes without schemas",
        "onelake-write-types-no-schemas$", ("delta",), True,
    ),
    ("preview-livy", "Livy on preview runtime", "runtime-compatibility", (), True),
)


def select_groups(lane, groups):
    requested = {name.strip() for name in groups.split(",")} if groups.strip() else set()
    result, known = {}, set()
    for selected_lane, runtime, definitions in (
        ("core", "1.3", CORE),
        ("preview", "2.0", PREVIEW),
    ):
        result[selected_lane] = {"include": []}
        if lane not in ("all", selected_lane):
            continue
        for name, label, filter_suffix, drivers, spark in definitions:
            known.add(name)
            if requested and name not in requested:
                continue
            result[selected_lane]["include"].append({
                "label": label,
                "filter": f"integration-fabric-{filter_suffix}",
                "lane": selected_lane,
                "runtime": runtime,
                "odbc": "odbc" in drivers,
                "adbc": "adbc" in drivers,
                "delta": "delta" in drivers,
                "spark": spark,
            })
    if unknown := requested - known:
        raise ValueError(f"Unknown test groups for lane {lane}: {', '.join(sorted(unknown))}")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lane", choices=("all", "core", "preview"), required=True)
    parser.add_argument("--groups", default="")
    args = parser.parse_args(argv)
    try:
        matrices = select_groups(args.lane, args.groups)
    except ValueError as error:
        parser.error(str(error))
    for lane, matrix in matrices.items():
        print(f"{lane}={json.dumps(matrix)}")
        print(f"{lane}_selected={'true' if matrix['include'] else 'false'}")


if __name__ == "__main__":
    main()
