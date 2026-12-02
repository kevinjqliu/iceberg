#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
"""Summarizes the metadata.json probe runs.

usage: ci_summarize.py <artifacts dir> <output dir>

The artifacts dir holds one directory per job, named mj-<mode>-<suite>, with probe/*.tsv and
xml/<module>/*.xml inside. Failures of the record mode are the baseline: a test only counts
against the fail or null mode when it did not also fail there.
"""

import collections
import glob
import os
import re
import sys
import xml.etree.ElementTree as ET

MODES = ["record", "fail", "null"]
PLUMBING = (
    "HadoopFileIO.",
    "InMemoryFileIO.",
    "ResolvingFileIO.",
    "EncryptingFileIO.",
    "TableMetadataParser.read",
    "Tasks$",
    "Tasks.",
    "HadoopInputFile.",
    "MetadataJsonProbe",
)
FRAME = re.compile(r"^\s*at (?:[\w.]+//)?(org\.apache\.iceberg\.[\w.$]+)\.([\w$<>]+)\(")


def is_test_class(simple_name):
    outer = simple_name.split("$")[0]
    return (
        outer.startswith("Test")
        or outer.endswith("TestBase")
        or outer.endswith("Tests")
        or outer.endswith("TestHelpers")
        or outer.endswith("Assertions")
        or outer in ("TestTables", "ValidationHelpers", "SparkTestHelperBase")
    )


def cause_frame(trace):
    """First production Iceberg frame of the root cause."""
    lines = trace.splitlines()
    last_cause = max([i for i, line in enumerate(lines) if line.startswith("Caused by:")] or [0])
    for start in (last_cause, 0):
        for line in lines[start:]:
            match = FRAME.match(line)
            if match:
                simple = match.group(1).rsplit(".", 1)[-1]
                name = simple + "." + match.group(2)
                helper = name.startswith(PLUMBING) or simple.startswith(("DataFiles$", "StaticDataTask"))
                if not is_test_class(simple) and not helper:
                    return name
    return "(no production frame)"


def catalog_of(text):
    match = re.search(r"catalogName\s*=\s*(\w+)", text)
    if match:
        return match.group(1)
    match = re.search(r"\b(testrest|testhive|testhadoop|spark_catalog)\b", text)
    return match.group(1) if match else "?"


def load_job(job_dir):
    tests = {}
    for path in glob.glob(os.path.join(job_dir, "xml", "*", "*.xml")):
        module = os.path.basename(os.path.dirname(path))
        try:
            root = ET.parse(path).getroot()
        except ET.ParseError:
            continue

        for case in root.iter("testcase"):
            key = (module, case.get("classname", ""), case.get("name", ""))
            failure = case.find("failure")
            if failure is None:
                failure = case.find("error")

            if failure is not None:
                trace = failure.text or ""
                message = (failure.get("message") or trace[:300]).replace("\n", " ").replace("\t", " ")
                tests[key] = {
                    "status": "failed",
                    "message": message[:300],
                    "probe": "[mj-probe]" in trace or "[mj-probe]" in message,
                    "cause": cause_frame(trace),
                    "catalog": catalog_of(key[2] + " " + key[1] + " " + trace[:2000]),
                }
            elif key not in tests:
                tests[key] = {"status": "skipped" if case.find("skipped") is not None else "passed"}

    return tests


def load_probe(job_dir):
    sites = collections.Counter()
    site_tests = collections.defaultdict(set)
    for path in glob.glob(os.path.join(job_dir, "probe", "*.tsv")):
        with open(path, encoding="utf-8", errors="replace") as lines:
            for line in lines:
                parts = line.rstrip("\n").split("\t")
                if len(parts) < 6:
                    continue

                op, test, signature = parts[1], parts[2], parts[5]
                frames = [frame for frame in signature.split(" < ") if frame]
                callers = [frame for frame in frames if not frame.startswith(PLUMBING)]
                first = re.sub(r":-?\d+$", "", callers[0]) if callers else "(pool thread)"
                kind = "test code" if is_test_class(first.split(".")[0]) else "production"
                key = (kind, op, first)
                sites[key] += 1
                site_tests[key].add(test.split(".")[0])

    return sites, site_tests


def main(artifacts, out):
    jobs = {}
    for job_dir in sorted(glob.glob(os.path.join(artifacts, "mj-*"))):
        mode, _, suite = os.path.basename(job_dir)[3:].partition("-")
        jobs[(mode, suite)] = (load_job(job_dir), load_probe(job_dir))

    suites = sorted({suite for _, suite in jobs})
    summary = ["# metadata.json probe results", ""]
    summary.append("Baseline = the record mode (behavior unchanged). A failure is *new* when the same test")
    summary.append("did not fail in the record mode of the same suite.")
    summary.append("")
    summary.append("| suite | mode | tests | failed | skipped | new failures | new, REST rows | new, probe in trace |")
    summary.append("|---|---|---|---|---|---|---|---|")

    failure_rows = []
    causes = {mode: collections.Counter() for mode in MODES}
    cause_examples = {}
    classes = {mode: collections.Counter() for mode in MODES}
    for suite in suites:
        baseline = {
            key for key, test in jobs.get(("record", suite), ({}, None))[0].items() if test["status"] == "failed"
        }
        for mode in MODES:
            if (mode, suite) not in jobs:
                summary.append(f"| {suite} | {mode} | no results | | | | | |")
                continue

            tests = jobs[(mode, suite)][0]
            failed = {key: test for key, test in tests.items() if test["status"] == "failed"}
            skipped = sum(1 for test in tests.values() if test["status"] == "skipped")
            new = {key: test for key, test in failed.items() if mode == "record" or key not in baseline}
            rest = sum(1 for test in new.values() if "rest" in test["catalog"].lower())
            probe = sum(1 for test in new.values() if test["probe"])
            new_count = "-" if mode == "record" else str(len(new))
            summary.append(
                f"| {suite} | {mode} | {len(tests)} | {len(failed)} | {skipped} | {new_count} "
                f"| {'-' if mode == 'record' else rest} | {'-' if mode == 'record' else probe} |"
            )
            for key, test in sorted(failed.items()):
                is_new = mode != "record" and key not in baseline
                failure_rows.append(
                    "\t".join(
                        [
                            mode,
                            suite,
                            key[0],
                            key[1],
                            key[2].replace("\t", " "),
                            "new" if is_new else "baseline",
                            test["catalog"],
                            "probe" if test["probe"] else "",
                            test["cause"],
                            test["message"],
                        ]
                    )
                )
                if is_new:
                    causes[mode][(suite, test["cause"])] += 1
                    cause_examples.setdefault((mode, suite, test["cause"]), key[1].rsplit(".", 1)[-1] + "." + key[2][:60])
                    classes[mode][(suite, key[1].rsplit(".", 1)[-1])] += 1

    for mode in ("fail", "null"):
        summary += ["", f"## New failures in {mode} mode, by root-cause frame (top 40)", ""]
        summary += ["| count | suite | frame | example |", "|---|---|---|---|"]
        for (suite, cause), count in causes[mode].most_common(40):
            example = cause_examples[(mode, suite, cause)].replace("|", "/")
            summary.append(f"| {count} | {suite} | `{cause}` | {example} |")

        summary += ["", f"## New failures in {mode} mode, by test class (top 40)", ""]
        summary += ["| count | suite | class |", "|---|---|---|"]
        for (suite, name), count in classes[mode].most_common(40):
            summary.append(f"| {count} | {suite} | {name} |")

    site_rows = []
    summary += ["", "## Accesses to metadata.json from outside a catalog implementation", ""]
    summary.append("From the probe log of the record and fail modes: the first caller above the FileIO or parser.")
    summary += ["", "| suite | mode | kind | op | caller | events | test classes |", "|---|---|---|---|---|---|---|"]
    for suite in suites:
        for mode in ("record", "fail"):
            if (mode, suite) not in jobs:
                continue

            sites, site_tests = jobs[(mode, suite)][1]
            for key, count in sorted(sites.items(), key=lambda item: (item[0][0], -len(site_tests[item[0]]), -item[1])):
                names = sorted(site_tests[key])
                site_rows.append("\t".join([suite, mode, key[0], key[1], key[2], str(count), str(len(names)), ",".join(names)]))
                if key[0] == "production" and mode == "record":
                    summary.append(f"| {suite} | {mode} | {key[0]} | {key[1]} | `{key[2]}` | {count} | {len(names)} |")

    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "SUMMARY.md"), "w", encoding="utf-8") as handle:
        handle.write("\n".join(summary) + "\n")

    with open(os.path.join(out, "failures.tsv"), "w", encoding="utf-8") as handle:
        handle.write("mode\tsuite\tmodule\tclass\ttest\tnew\tcatalog\tprobe\tcause\tmessage\n")
        handle.write("\n".join(failure_rows) + "\n")

    with open(os.path.join(out, "callsites.tsv"), "w", encoding="utf-8") as handle:
        handle.write("suite\tmode\tkind\top\tcaller\tevents\ttest_classes\tclasses\n")
        handle.write("\n".join(site_rows) + "\n")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
