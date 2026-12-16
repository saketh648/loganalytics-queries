#!/usr/bin/env python3
"""Validate a bronze registry and emit For-each inputs JSON for the factory job.

Whole-team automation model:
  registry YAML (one entry per source table, reviewed in GitLab)
    -> this generator validates regulation rules and emits sources_json
    -> one tenant bronze factory job, For-each task over sources_json
    -> each iteration runs 01b_bronze_autoloader.py for ONE table,
       with its own checkpoint, as the tenant SP.

Usage:
  python3 generate_bronze_factory.py bronze_registry.yml --tenant team_a
  # prints sources_json to pass as the job parameter / bundle variable
"""
import argparse
import json
import sys

import yaml

REQUIRED = ["tenant", "source_name", "owner", "landing_path", "source_format",
            "bronze_table", "checkpoint_path"]
FORMATS = {"csv", "parquet", "json"}
GLOB = {"csv": "*.csv", "parquet": "*.parquet", "json": "*.json"}


def fail(msg):
    print(f"REGISTRY ERROR: {msg}", file=sys.stderr)
    sys.exit(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("registry")
    parser.add_argument("--tenant", help="Only emit sources for this tenant")
    parser.add_argument("--landing-root", default="",
                        help="Prefix for landing_path, e.g. abfss://landing@acct.dfs.core.windows.net/")
    args = parser.parse_args()

    with open(args.registry) as f:
        sources = (yaml.safe_load(f) or {}).get("sources") or []
    if not sources:
        fail("no sources in registry")

    seen_tables, seen_checkpoints, seen_paths = set(), set(), set()
    out = []
    for s in sources:
        for field in REQUIRED:
            if not s.get(field):
                fail(f"source {s.get('source_name', '?')}: missing {field}")
        if args.tenant and s["tenant"] != args.tenant:
            continue
        if "<" in json.dumps(s):
            fail(f"source {s['source_name']}: placeholder <...> not filled in")
        if s["source_format"] not in FORMATS:
            fail(f"source {s['source_name']}: format must be one of {FORMATS}")
        if s["tenant"] not in s["landing_path"]:
            fail(f"source {s['source_name']}: landing_path must be inside tenant folder")
        if "/incoming/" not in s["landing_path"]:
            fail(f"source {s['source_name']}: landing_path must be .../incoming/<source>/, never incoming/ root")
        if "bronze" not in s["bronze_table"]:
            fail(f"source {s['source_name']}: bronze_table must be in a bronze schema")
        for value, seen, label in [(s["bronze_table"], seen_tables, "bronze_table"),
                                   (s["checkpoint_path"], seen_checkpoints, "checkpoint_path"),
                                   (s["landing_path"], seen_paths, "landing_path")]:
            if value in seen:
                fail(f"duplicate {label}: {value}")
            seen.add(value)
        out.append({
            "tenant": s["tenant"],
            "source_name": s["source_name"],
            "source_path": args.landing_root.rstrip("/") + "/" + s["landing_path"].lstrip("/")
                           if args.landing_root else s["landing_path"],
            "source_format": s["source_format"],
            "bronze_table": s["bronze_table"],
            "checkpoint_path": s["checkpoint_path"],
            "schema_evolution_mode": s.get("schema_evolution_mode", "addNewColumns"),
            "path_glob_filter": GLOB[s["source_format"]],
            "max_files_per_trigger": str(s.get("max_files_per_trigger", 1000)),
            "include_existing_files": str(s.get("include_existing_files", True)).lower(),
            "landing_root": args.landing_root,
            "control_table": s.get("control_table", ""),
        })

    if not out:
        fail(f"no sources for tenant {args.tenant}")
    print(json.dumps(out))


if __name__ == "__main__":
    main()
