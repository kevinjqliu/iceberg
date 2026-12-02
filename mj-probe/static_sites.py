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
"""Lists production code outside of catalog implementations that uses the metadata file.

usage: static_sites.py <repo root> [<output tsv>]

This does not depend on test coverage: it is every line that reads the metadata file location, the
metadata log, or reads or writes a metadata file. Only the engine versions that the probe workflow
runs are scanned.
"""

import os
import re
import sys

PATTERN = re.compile(
    r"metadataFileLocation\(\)"
    r"|TableUtil\.metadataFileLocation\("
    r"|\.previousFiles\(\)"
    r"|TableMetadataParser\.(read|write|overwrite|internalWrite)\("
    r"|new StaticTableOperations\("
    r"|ReachableFileUtil\.metadataFileLocations\("
)
KINDS = [
    ("read", re.compile(r"TableMetadataParser\.read\(")),
    ("static-ops", re.compile(r"new StaticTableOperations\(")),
    ("write", re.compile(r"TableMetadataParser\.(write|overwrite|internalWrite)\(")),
    ("log", re.compile(r"\.previousFiles\(\)|ReachableFileUtil\.metadataFileLocations\(")),
    ("location", re.compile(r"metadataFileLocation\(")),
]
DECLARATION = re.compile(r"^(public |protected |private |default |static |abstract )*[\w.<>\[\]]+ metadataFileLocation\(\)\s*[{;]")
SKIPPED_VERSIONS = re.compile(r"spark/v(4\.0|4\.1)/|flink/v2\.2/")
NOT_CATALOG_IMPLS = {
    "RESTCatalog",
    "RESTSessionCatalog",
    "CachingCatalog",
    "BaseSessionCatalog",
    "BaseViewSessionCatalog",
    "SparkCatalog",
    "SparkSessionCatalog",
    "SparkCachedTableCatalog",
    "SparkRewriteTableCatalog",
    "SparkFunctionCatalog",
    "ProcedureCatalog",
    "HasIcebergCatalog",
    "BaseCatalog",
    "FlinkCatalog",
    "Catalog",
    "ViewCatalog",
    "SessionCatalog",
}
CATALOG_CLASSES = {
    "HadoopTables",
    "CatalogHandlers",
    "BaseMetastoreOperations",
    "NessieIcebergClient",
    "HMSTablePropertyHelper",
    "LoadTableResponse",
    "LoadTableResponseParser",
    # the accessors themselves
    "TableMetadata",
    "TableMetadataParser",
    "MetadataJsonProbe",
}


def is_catalog_impl(name):
    if name in CATALOG_CLASSES:
        return True

    if "TableOperations" in name and name not in ("StaticTableOperations",):
        return True

    if "ViewOperations" in name:
        return True

    return name.endswith("Catalog") and name not in NOT_CATALOG_IMPLS


def scan(root):
    sites = []
    for directory, _, files in os.walk(root):
        normalized = directory.replace(os.sep, "/") + "/"
        if "/src/main/" not in normalized or SKIPPED_VERSIONS.search(normalized):
            continue

        for name in files:
            if not name.endswith((".java", ".scala")):
                continue

            simple = name.rsplit(".", 1)[0]
            # views keep their own metadata file and are out of scope
            if is_catalog_impl(simple) or "View" in simple:
                continue

            path = os.path.join(directory, name)
            with open(path, encoding="utf-8") as lines:
                for number, line in enumerate(lines, 1):
                    text = line.strip()
                    if text.startswith(("*", "//", "import ", "/*")) or not PATTERN.search(text):
                        continue

                    if DECLARATION.match(text):
                        continue

                    kind = next(kind for kind, pattern in KINDS if pattern.search(text))
                    sites.append((os.path.relpath(path, root), number, simple, kind, text[:160]))

    return sorted(sites)


def main(root, out=None):
    sites = scan(root)
    rows = ["path\tline\tclass\tkind\ttext"] + ["\t".join(map(str, site)) for site in sites]
    if out:
        with open(out, "w", encoding="utf-8") as handle:
            handle.write("\n".join(rows) + "\n")
    else:
        print("\n".join(rows))


if __name__ == "__main__":
    main(*sys.argv[1:3])
