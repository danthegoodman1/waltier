#!/usr/bin/env python3
"""Compare four revisions with the same Unix fixtures. Split preparation,
compilation and measurement so timed runs execute prebuilt binaries only.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess

ROOT = Path(__file__).resolve().parents[1]
BENCHES = {"resources": ["recovery", "spare"], "review": ["--small", "--pooled"]}


def output(*args, cwd=ROOT):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def prepare(work, refs):
    work.mkdir(parents=True, exist_ok=False)
    versions = {}
    for label, ref in refs.items():
        commit = output("git", "rev-parse", "--verify", f"{ref}^{{commit}}")
        versions[label] = commit
        source = work / label
        source.mkdir()
        archive = work / f"{label}.tar"
        output("git", "archive", commit, "-o", archive)
        output("tar", "-xf", archive, "-C", source)
    (work / "sources.json").write_text(json.dumps({"versions": versions}))


def build(work):
    info = json.loads((work / "sources.json").read_text())
    info["fixtures"] = {
        name: hashlib.sha256((ROOT / f"benches/{name}.rs").read_bytes()).hexdigest()
        for name in BENCHES
    }
    info["rustc"] = output("rustc", "--version")
    target = work / "target"
    for label in info["versions"]:
        source = work / label
        for name in BENCHES:
            shutil.copyfile(ROOT / f"benches/{name}.rs", source / f"benches/{name}.rs")
        # Only share dependencies. Force a fresh package build for each
        # archived checkout, even when timestamps and package names match.
        if target.exists():
            output("cargo", "clean", "--release", "--offline", "-p", "waltier",
                   "--target-dir", target, cwd=source)
        messages = output(
            "cargo", "bench", "--locked", "--offline", "--no-run", "--message-format=json",
            "--bench", "resources", "--bench", "review", "--target-dir", target, cwd=source,
        )
        paths = {m["target"]["name"]: m["executable"]
                 for m in map(json.loads, messages.splitlines()) if m.get("executable")}
        for name in BENCHES:
            shutil.copy2(paths[name], work / f"{label}-{name}")
    (work / "build.json").write_text(json.dumps(info))


def sample(work, label):
    cases = {}
    for name, modes in BENCHES.items():
        for mode in modes:
            for line in output(work / f"{label}-{name}", mode).splitlines():
                case, fields = line.split(": ")
                cases[case] = {k: float(v) for k, v in (field.split("=") for field in fields.split())}
    return cases


def measure(work, args):
    if args.cpu is not None:
        os.sched_setaffinity(0, {args.cpu})
    info = json.loads((work / "build.json").read_text())
    labels = list(info["versions"])
    runs = {label: [] for label in labels}
    info.update(platform=platform.platform(), cpu=args.cpu, warmups=1, order=[], runs=runs, medians={})
    for label in labels:
        sample(work, label)
    for i in range(args.rounds):
        index = i % len(labels)
        order = labels[index:] + labels[:index]
        if (i // len(labels)) % 2:
            order.reverse()
        info["order"].append(order)
        for label in order:
            runs[label].append(sample(work, label))
        print(f"Measured round {i+1}/{args.rounds}", flush=True)

    for label, samples in runs.items():
        info["medians"][label] = {
            case: {key: statistics.median(s[case][key] for s in samples) for key in fields}
            for case, fields in samples[0].items()
        }
    args.output.write_text(json.dumps(info, indent=2) + "\n")
    for baseline, result in zip(runs["baseline"], runs["candidate"]):
        for case in ["steady_batch64_rtt1", "extended_batch64_rtt0"]:
            for key in ["gets", "puts", "deletes", "uploaded_bytes_per_entry"]:
                assert result[case][key] == baseline[case][key], (case, key)
        for case in ["small", "live16m", "snapshot16m"]:
            cold, warm = result[f"{case}_cold"], result[f"{case}_warm"]
            assert warm["peak_bytes"] <= cold["peak_bytes"] + (1 << 20)
            assert warm["hits"] == 1 and warm["gets"] == warm["downloaded"] == 0
            assert warm["wal_publications"] == 0 and cold["wal_publications"] == 1
            assert result[f"{case}_poll"]["peak_bytes"] < 4096
        assert result["live16m_warm"]["peak_bytes"] < 36 << 20
        assert result["snapshot16m_warm"]["peak_bytes"] < 20 << 20
        assert result["spare"]["retained_bytes"] < 1 << 20
        assert result["pooled_put"]["connections"] == 1
    steady = info["medians"]["candidate"]["steady_batch64_rtt1"]
    assert steady["entries_s"] >= 30000 and steady["p99_ms"] < 5


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["prepare", "build", "measure"])
    parser.add_argument("work", type=Path)
    parser.add_argument("--baseline", default="c642a4f")
    parser.add_argument("--before", default="7435fdb")
    parser.add_argument("--untrimmed", default="e7e3d93")
    parser.add_argument("--candidate", default="HEAD")
    parser.add_argument("--cpu", type=int)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--output", type=Path, default=Path("recovery-results.json"))
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    work = args.work.resolve()
    if args.phase == "prepare":
        labels = ["baseline", "before", "untrimmed", "candidate"]
        prepare(work, {name: getattr(args, name) for name in labels})
    elif args.phase == "build":
        build(work)
    else:
        measure(work, args)
