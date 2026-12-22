"""Compose the Nightly source using Git objects only. Never check out upstream code."""
import argparse
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

CONTROL = ".github/gorynych"
LOCK = CONTROL + "/lock.json"
PATCHES = CONTROL + "/patches.json"
WORKFLOWS = ".github/workflows"


def git(*args, data=None):
    command = ["git", *args]
    result = subprocess.run(command, input=data, stdout=subprocess.PIPE)
    if result.returncode:
        raise SystemExit(f"{' '.join(command)} failed\n{result.stdout.decode(errors='replace')}")
    return result.stdout.decode().strip()


def version(tag):
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
        raise SystemExit(f"Expected a stable tag, got {tag}")
    return tuple(map(int, tag[1:].split(".")))


def source(rev):
    # Exclude fork controls and all upstream Actions definitions, even new ones.
    git("read-tree", rev)
    git("rm", "--cached", "-r", "-q", "-f", "--ignore-unmatch", "--", WORKFLOWS, CONTROL)
    return git("write-tree")


def compose(base, patches):
    tree = source(base)
    for patch in patches:
        sha = patch["commit"]
        print(f"Applying {patch['name']} {sha}", flush=True)
        parents = git("show", "-s", "--format=%P", sha).split()
        if len(parents) != 1:
            raise SystemExit(f"Expected one parent for {sha}")
        parent = source(parents[0])
        change = source(sha)
        merged = git("merge-tree", "--write-tree", "--merge-base=" + parent, tree, change)
        if merged == tree:
            raise SystemExit(f"Redundant patch: {patch['name']}. Check upstream before removing it.")
        tree = merged
    return tree


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--fetch", action="store_true")
    parser.add_argument("--initial", action="store_true", help="Print the lock for an already ported tree")
    args = parser.parse_args()
    tag = args.tag
    version(tag)
    patches = json.loads(Path(PATCHES).read_bytes())
    pins = [patch["commit"] for patch in patches]
    if not pins or len(set(pins)) != len(pins) or not all(re.fullmatch("[0-9a-f]{40}", p) for p in pins):
        raise SystemExit("Expected distinct full patch SHAs")
    if args.fetch:
        git("fetch", "--no-tags", "--depth=1", "https://github.com/zed-industries/zed.git", "refs/tags/" + tag)
        base = git("rev-parse", "FETCH_HEAD^{commit}")
        git("fetch", "--no-tags", "--depth=2", "origin", *pins)
    else:
        base = git("rev-parse", "refs/tags/" + tag + "^{commit}")
    if not re.search(r'^version = "' + re.escape(tag[1:]) + '"$', git("show", base + ":crates/zed/Cargo.toml"), re.M):
        raise SystemExit("Tag and Zed version disagree")

    old = {} if args.initial else json.loads(git("show", "HEAD:" + LOCK))
    if old and (version(tag) < version(old["tag"]) or (tag == old["tag"] and old["upstream"] != base)):
        raise SystemExit("Upstream release moved backwards or was retagged")
    current = source("HEAD")
    if old and current != old["source"]:
        raise SystemExit("Untracked source changes on gorynych. Port them to patch branches first.")
    tree = compose(base, patches)
    revision = 1
    if old and old["tag"] == tag:
        revision = old["revision"] + int(old["patches"] != pins)
        if old["patches"] == pins and tree != current:
            raise SystemExit("Pinned recipe no longer reproduces the source")
    lock = dict(tag=tag, upstream=base, revision=revision, source=tree, patches=pins)
    encoded = (json.dumps(lock, indent=2) + "\n").encode()
    if args.initial:
        if tree != current:
            raise SystemExit("Initial series differs from the reviewed checkout")
        print(encoded.decode())
        return

    git("read-tree", tree)
    git("restore", "--source=HEAD", "--staged", "--", CONTROL, WORKFLOWS)
    blob = git("hash-object", "-w", "--stdin", data=encoded)
    git("update-index", "--add", "--cacheinfo", "100644", blob, LOCK)
    result = git("write-tree")
    target = git("rev-parse", "HEAD")
    if result != git("rev-parse", "HEAD^{tree}"):
        target = git("commit-tree", result, "-p", target, "-p", base,
                     "-m", f"Build Zed {tag}-gorynych.{revision} from the pinned series")
    print(f"{tag}-gorynych.{revision} {target}")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as file:
            print("commit=" + target, file=file)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        os.environ["GIT_INDEX_FILE"] = str(Path(directory) / "index")
        main()
