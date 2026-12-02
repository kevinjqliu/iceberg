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

usage: ci_summarize.py <artifacts dir> <output dir> [<repo root>]

The artifacts dir holds one directory per job, named mj-<mode>-<suite>, with probe/*.tsv and
xml/<module>/*.xml inside. Failures of the record mode are the baseline: a test only counts
against another mode when it did not also fail there.
"""

import collections
import glob
import os
import re
import sys
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import static_sites  # noqa: E402

MODES = ["record", "fail", "null", "nullall"]
BREAKING = ["fail", "null", "nullall"]
# frames between the probe and the code that asked for the file or its location
PLUMBING = (
    "HadoopFileIO.",
    "InMemoryFileIO.",
    "ResolvingFileIO.",
    "EncryptingFileIO.",
    "Files.localInput",
    "TestTables$LocalFileIO.",
    "TableMetadataParser.read",
    "TableMetadataParser.write",
    "TableMetadataParser.overwrite",
    "TableMetadataParser.internalWrite",
    "TableMetadataParser.toJson",
    "TableMetadata.metadataFileLocation",
    "TableMetadata.previousFiles",
    "TableUtil.metadataFileLocation",
    "SerializableTable.metadataFileLocation",
    "Tasks$",
    "Tasks.",
    "HadoopInputFile.",
    "MetadataJsonProbe",
)
# frames of the generic table API, skipped when looking for who triggered a reload
TABLE_API = (
    "StaticTableOperations.",
    "BaseTable.",
    "BaseTable$",
    "SerializableTable.",
    "SerializableTable$",
    "BaseMetadataTable.",
    "Table.",
    "HasTableOperations.",
)
NEEDS = {
    "read": "bytes",
    "newInputFile": "stat",
    "location": "string",
    "log": "log",
    "write": "writes",
    "delete": "deletes",
}
VERSION_DIRS = {
    "spark-3.5": "spark/v3.5/",
    "spark-ext-3.5": "spark/v3.5/",
    "spark-4.2": "spark/v4.2/",
    "spark-ext-4.2": "spark/v4.2/",
    "flink-1.20": "flink/v1.20/",
    "flink-2.3": "flink/v2.3/",
}
FRAME = re.compile(r"^\s*at (?:[\w.]+//)?(org\.apache\.iceberg\.[\w.$]+)\.([\w$<>]+)\(")


def is_test_class(simple_name):
    outer = simple_name.split("$")[0]
    return (
        outer.startswith("Test")
        or outer.endswith("TestBase")
        or outer.endswith("Tests")
        or outer.endswith("TestHelpers")
        or outer.endswith("Assertions")
        or outer.endswith("Extension")
        or outer in ("SimpleDataUtil", "ValidationHelpers", "SparkTestHelperBase", "HadoopTableTestBase")
    )


def strip_line(frame):
    return re.sub(r":-?\d+$", "", frame)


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
                helper = (
                    name.startswith(PLUMBING)
                    or simple.startswith(("DataFiles$", "StaticDataTask", "Preconditions", "ValidationException"))
                    or ".exceptions." in match.group(1)
                )
                if not is_test_class(simple) and not helper:
                    return name
    return "(no production frame)"


def load_job(job_dir):
    """All test cases of a job. Parameter rows that share a name are counted separately."""
    cases = []
    for path in glob.glob(os.path.join(job_dir, "xml", "*", "*.xml")):
        module = os.path.basename(os.path.dirname(path))
        try:
            root = ET.parse(path).getroot()
        except ET.ParseError:
            continue

        # a suite report repeats the cases of the classes it runs
        if (root.get("name") or "").endswith("Suite"):
            continue

        for case in root.iter("testcase"):
            key = (module, case.get("classname", ""), case.get("name", ""))
            failure = case.find("failure")
            if failure is None:
                failure = case.find("error")

            if failure is not None:
                trace = failure.text or ""
                message = (failure.get("message") or trace[:300]).replace("\n", " ").replace("\t", " ")
                cases.append(
                    {
                        "key": key,
                        "status": "failed",
                        "message": message[:300],
                        "probe": "[mj-probe]" in trace or "[mj-probe]" in message,
                        "cause": cause_frame(trace),
                        "rest": "org.apache.iceberg.rest." in trace,
                    }
                )
            else:
                skipped = case.find("skipped") is not None
                cases.append({"key": key, "status": "skipped" if skipped else "passed"})

    return cases


def load_probe(job_dir):
    events = []
    for path in glob.glob(os.path.join(job_dir, "probe", "*.tsv")):
        with open(path, encoding="utf-8", errors="replace") as lines:
            for line in lines:
                parts = line.rstrip("\n").split("\t")
                if len(parts) >= 6:
                    frames = [frame for frame in parts[5].split(" < ") if frame]
                    events.append((parts[1], parts[2], frames))

    return events


def first_caller(frames):
    callers = [frame for frame in frames if not frame.startswith(PLUMBING)]
    return callers[0] if callers else None


def main(artifacts, out, repo=None):
    jobs = {}
    for job_dir in sorted(glob.glob(os.path.join(artifacts, "mj-*"))):
        mode, _, suite = os.path.basename(job_dir)[3:].partition("-")
        jobs[(mode, suite)] = (load_job(job_dir), load_probe(job_dir))

    suites = sorted({suite for _, suite in jobs})
    summary = ["# metadata.json probe results", ""]
    summary += [
        "Modes: **record** changes nothing and logs every use (it is also the baseline), **fail** makes",
        "metadata.json look missing to code outside of catalog implementations, **null** makes the REST",
        "client drop `metadata-location`, **nullall** makes the metadata file location null for code",
        "outside of catalog implementations, for every catalog.",
        "",
        "## Tests",
        "",
        "| suite | mode | tests | failed | skipped | new failures | new, probe in trace |",
        "|---|---|---|---|---|---|---|",
    ]

    failure_rows = []
    causes = {mode: collections.Counter() for mode in BREAKING}
    cause_suites = collections.defaultdict(set)
    cause_examples = {}
    classes = {mode: collections.Counter() for mode in BREAKING}
    for suite in suites:
        record_cases = jobs.get(("record", suite), ([], []))[0]
        baseline = {case["key"] for case in record_cases if case["status"] == "failed"}
        for mode in MODES:
            if (mode, suite) not in jobs:
                continue

            cases = jobs[(mode, suite)][0]
            failed = [case for case in cases if case["status"] == "failed"]
            skipped = sum(1 for case in cases if case["status"] == "skipped")
            new = [case for case in failed if mode != "record" and case["key"] not in baseline]
            probe = sum(1 for case in new if case["probe"])
            dash = mode == "record"
            summary.append(
                f"| {suite} | {mode} | {len(cases)} | {len(failed)} | {skipped} "
                f"| {'-' if dash else len(new)} | {'-' if dash else probe} |"
            )
            for case in failed:
                key = case["key"]
                is_new = mode != "record" and key not in baseline
                simple_class = key[1].rsplit(".", 1)[-1]
                failure_rows.append(
                    "\t".join(
                        [
                            mode,
                            suite,
                            key[0],
                            key[1],
                            key[2].replace("\t", " "),
                            "new" if is_new else "baseline",
                            "rest-in-trace" if case["rest"] else "",
                            "probe" if case["probe"] else "",
                            case["cause"],
                            case["message"],
                        ]
                    )
                )
                if is_new:
                    causes[mode][case["cause"]] += 1
                    cause_suites[(mode, case["cause"])].add(suite)
                    cause_examples.setdefault((mode, case["cause"]), simple_class + "." + key[2][:60])
                    classes[mode][(suite, simple_class)] += 1

    # ---- call sites: who uses the file, its location or the metadata log
    sites = collections.defaultdict(lambda: {"needs": set(), "suites": set(), "tests": set(), "events": 0})
    test_sites = collections.Counter()
    reloads = collections.defaultdict(lambda: {"suites": set(), "tests": set(), "events": 0})
    exemptions = collections.defaultdict(lambda: {"suites": set(), "count": 0})
    dynamic_lines = collections.defaultdict(set)
    reload_classes = collections.defaultdict(set)
    for (mode, suite), (_, events) in jobs.items():
        for op, test, frames in events:
            if op.startswith("exempt-"):
                inner = first_caller(frames)
                key = (op[7:], test, strip_line(inner) if inner else "(direct)")
                exemptions[key]["suites"].add(suite)
                exemptions[key]["count"] += 1
                continue

            reload = any(frame.startswith("StaticTableOperations.current") for frame in frames)
            for frame in frames:
                match = re.match(r"^([\w]+)(?:\$[\w$]+)?\.[\w$<>]+:(-?\d+)$", frame)
                if match:
                    dynamic_lines[(match.group(1), int(match.group(2)))].add(suite)
                    if reload:
                        reload_classes[match.group(1)].add(suite)

            if mode != "record":
                continue

            caller = first_caller(frames)
            if caller is None:
                if op != "delete":
                    test_sites[("(no caller frame)", op)] += 1
                continue

            name = strip_line(caller)
            if is_test_class(name.split(".")[0]):
                test_sites[(name.split(".")[0].split("$")[0], op)] += 1
                continue

            site = sites[name]
            site["needs"].add(NEEDS.get(op, op))
            site["suites"].add(suite)
            site["tests"].add(test.split(".")[0])
            site["events"] += 1

            if name.startswith("StaticTableOperations.") and op == "newInputFile":
                stripped = [strip_line(frame) for frame in frames if not frame.startswith(PLUMBING)]
                via = [
                    frame
                    for frame in stripped
                    if frame.startswith("SerializableTable.")
                    and not frame.startswith(("SerializableTable.lazyTable", "SerializableTable.newTable"))
                ]
                engine = [frame for frame in stripped if not frame.startswith(TABLE_API)]
                engine = [frame for frame in engine if not is_test_class(frame.split(".")[0])]
                key = (via[0] if via else "-", engine[0] if engine else "(called from test code)")
                reloads[key]["suites"].add(suite)
                reloads[key]["tests"].add(test.split(".")[0])
                reloads[key]["events"] += 1

    def breaks(mode, name):
        return str(causes[mode].get(name, 0)) if name in causes[mode] else ""

    summary += [
        "",
        "## Call sites outside of catalog implementations (record mode)",
        "",
        "The first production frame that asked for the file, its location or the metadata log.",
        "Needs: `bytes` reads the file, `stat` only opens a handle (length or existence), `string`",
        "only uses the location, `log` uses the metadata log, `writes` writes a metadata file.",
        "The last three columns are the new failures whose root-cause frame is this call site.",
        "",
        "| call site | needs | suites | test classes | fail | null | nullall |",
        "|---|---|---|---|---|---|---|",
    ]
    order = ["bytes", "stat", "writes", "log", "string", "deletes"]
    site_rows = []
    ranked_sites = sorted(sites.items(), key=lambda item: (-len(item[1]["suites"]), -len(item[1]["tests"]), item[0]))
    for name, site in ranked_sites:
        needs = ",".join(need for need in order if need in site["needs"])
        suite_list = ",".join(sorted(site["suites"]))
        summary.append(
            f"| `{name}` | {needs} | {suite_list} | {len(site['tests'])} "
            f"| {breaks('fail', name)} | {breaks('null', name)} | {breaks('nullall', name)} |"
        )
        site_rows.append("\t".join([name, needs, suite_list, str(len(site["tests"])), str(site["events"])]))

    summary += [
        "",
        "## Who triggers a reload of a serialized table from the file",
        "",
        "| table method | first engine frame | suites | test classes | events |",
        "|---|---|---|---|---|",
    ]
    reload_rows = []
    ranked_reloads = sorted(reloads.items(), key=lambda item: (-len(item[1]["suites"]), -item[1]["events"]))
    for (via, engine), data in ranked_reloads:
        suite_list = ",".join(sorted(data["suites"]))
        summary.append(f"| `{via}` | `{engine}` | {suite_list} | {len(data['tests'])} | {data['events']} |")
        reload_rows.append("\t".join([via, engine, suite_list, str(len(data["tests"])), str(data["events"])]))

    summary += ["", "## Accesses made directly by test code (record mode)", ""]
    helpers = len({name for name, _ in test_sites})
    summary.append(f"{sum(test_sites.values())} events from {helpers} test classes or helpers.")

    for mode in BREAKING:
        total = sum(causes[mode].values())
        summary += ["", f"## New failures in {mode} mode by root-cause frame ({total} failures, top 50)", ""]
        summary += ["| count | frame | suites | example |", "|---|---|---|---|"]
        for cause, count in causes[mode].most_common(50):
            example = cause_examples[(mode, cause)].replace("|", "/")
            suite_list = ",".join(sorted(cause_suites[(mode, cause)]))
            summary.append(f"| {count} | `{cause}` | {suite_list} | {example} |")

        summary += ["", f"## New failures in {mode} mode by test class (top 40)", ""]
        summary += ["| count | suite | class |", "|---|---|---|"]
        for (suite, name), count in classes[mode].most_common(40):
            summary.append(f"| {count} | {suite} | {name} |")

    # ---- static cross-reference
    static_rows = []
    if repo:
        found = static_sites.scan(repo)
        hit_count = 0
        summary += ["", "## Static call sites that no test reached", ""]
        summary.append("Lines that use the metadata file, its location or the metadata log, and that never")
        summary.append("appeared in a probe record of any suite and mode.")
        summary += ["", "| file | line | kind | code |", "|---|---|---|---|"]
        for path, number, simple, kind, text in found:
            hit_suites = dynamic_lines.get((simple, number), set())
            if kind == "static-ops":
                # the constructor call is never on a stack: match the class of a later reload
                hit_suites = hit_suites | reload_classes.get(simple, set())

            version = next((prefix for prefix in VERSION_DIRS.values() if path.startswith(prefix)), None)
            if version:
                hit_suites = {suite for suite in hit_suites if VERSION_DIRS.get(suite) == version}

            hit = bool(hit_suites)
            hit_count += hit
            row = [path, str(number), simple, kind, "hit" if hit else "not-hit", ",".join(sorted(hit_suites)), text]
            static_rows.append("\t".join(row))
            if not hit:
                code = text.replace("|", "\\|")[:110]
                summary.append(f"| {path.split('/src/main/')[0]} `{simple}` | {number} | {kind} | `{code}` |")

        summary += ["", f"{hit_count} of {len(found)} static call sites were reached by at least one test."]

    summary += [
        "",
        "## Audit: accesses exempt because a catalog frame was on the stack (record mode, top 60)",
        "",
        "| op | exempted by | first frame that asked | suites | count |",
        "|---|---|---|---|---|",
    ]
    exemption_rows = []
    ranked = sorted(exemptions.items(), key=lambda item: -item[1]["count"])
    for index, ((op, exempted_by, inner), data) in enumerate(ranked):
        suite_list = ",".join(sorted(data["suites"]))
        exemption_rows.append("\t".join([op, exempted_by, inner, suite_list, str(data["count"])]))
        if index < 60:
            summary.append(f"| {op} | `{exempted_by}` | `{inner}` | {suite_list} | {data['count']} |")

    os.makedirs(out, exist_ok=True)

    def dump(name, header, rows):
        with open(os.path.join(out, name), "w", encoding="utf-8") as handle:
            handle.write(header + "\n" + "\n".join(rows) + "\n")

    with open(os.path.join(out, "SUMMARY.md"), "w", encoding="utf-8") as handle:
        handle.write("\n".join(summary) + "\n")

    dump("failures.tsv", "mode\tsuite\tmodule\tclass\ttest\tnew\trest\tprobe\tcause\tmessage", failure_rows)
    dump("callsites.tsv", "call_site\tneeds\tsuites\ttest_classes\tevents", site_rows)
    dump("reload_callers.tsv", "table_method\tengine_frame\tsuites\ttest_classes\tevents", reload_rows)
    dump("static_sites.tsv", "path\tline\tclass\tkind\thit\tsuites\ttext", static_rows)
    dump("exemptions.tsv", "op\texempted_by\tinner_frame\tsuites\tcount", exemption_rows)


if __name__ == "__main__":
    main(*sys.argv[1:4])
