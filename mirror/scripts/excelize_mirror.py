#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
bufanyun/excelize -> Xihuan520/excelize 幂等完整镜像/离线归档器。

原则：
- 不 force push、不 prune、不删除远端分支/标签/Release/附件。
- 同名附件只在大小一致时跳过；不一致时保留旧资产并另存冲突副本。
- 每次运行使用独立时间戳归档 Release，历史运行不会被覆盖。
- Issue/PR 为 0 时仍生成完整索引、Wiki、Actions/附件探测与校验报告。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

UP = "bufanyun/excelize"
TGT = "Xihuan520/excelize"
REPO = "excelize"
RUN_ID = os.environ.get("RUN_ID") or datetime.now().strftime("%Y%m%d-%H%M%S")
RUN_TS = datetime.now(timezone.utc).isoformat()

ROOT = Path("/home/user/excelize-mirror-20270101")
BARE = ROOT / "bare"
# 首次失败运行可能留下已生成的 work/mirror；不删除，后续把它初始化为完整工作树。
WORK = ROOT / "work"
WIKI = ROOT / "wiki"
META = WORK / "mirror"
EXTRAS = ROOT / "extras"
SRC = ROOT / "source"
ARCH = ROOT / "archive" / RUN_ID
ASSETS = ARCH / "assets"
LOGS = ROOT / "logs"
SCRIPTS = ROOT / "scripts"
GENERIC = SCRIPTS / "excelize_generic.py"
RUN_SH = SCRIPTS / "run_excelize_mirror.sh"
ARCH_TAG = f"mirror-archive-{RUN_ID}"

for p in (EXTRAS, SRC, ARCH, ASSETS, LOGS, SCRIPTS):
    p.mkdir(parents=True, exist_ok=True)

warnings: list[str] = []
critical: list[str] = []


def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def save_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def run(cmd: list[str], cwd: Path | str | None = None, check: bool = True,
        timeout: int = 1800, env: dict | None = None):
    merged_env = dict(os.environ)
    merged_env["GIT_TERMINAL_PROMPT"] = "0"
    if env:
        merged_env.update(env)
    cp = subprocess.run(
        [str(x) for x in cmd], cwd=str(cwd) if cwd else None,
        text=True, capture_output=True, timeout=timeout, env=merged_env
    )
    if check and cp.returncode != 0:
        detail = (cp.stderr or cp.stdout or "").strip()[-1200:]
        raise RuntimeError(f"command failed ({cp.returncode}): {' '.join(map(str, cmd[:6]))}\n{detail}")
    return cp


def gh(args: list[str], check: bool = True, timeout: int = 300):
    last = ""
    for attempt in range(5):
        cp = run(["gh"] + args, check=False, timeout=timeout)
        if cp.returncode == 0:
            return cp
        last = (cp.stderr or cp.stdout or "").strip()
        retryable = any(x in last.lower() for x in (
            "rate limit", "http 50", "http 52", "timeout", "timed out",
            "connection reset", "temporarily unavailable", "http 429"
        ))
        if not retryable or attempt == 4:
            if check:
                raise RuntimeError(f"gh {' '.join(args[:4])} failed: {last[:1000]}")
            return cp
        log(f"gh retry {attempt + 1}/5: {last[:180]}")
        time.sleep(2 + attempt * 3)
    return cp


def gh_json(path: str, method: str = "GET", body: dict | None = None):
    args = ["api", path, "-X", method]
    if body:
        for k, v in body.items():
            args += ["-f", f"{k}={v}"]
    cp = gh(args)
    text = cp.stdout.strip()
    return json.loads(text) if text else None


def gh_paged(path: str, per_page: int = 100, max_pages: int = 300):
    out, page = [], 1
    sep = "&" if "?" in path else "?"
    while page <= max_pages:
        cp = gh(["api", f"{path}{sep}per_page={per_page}&page={page}"], check=False)
        if cp.returncode != 0:
            err = (cp.stderr or cp.stdout or "").strip()
            if "422" in err or "pagination is limited" in err.lower():
                raise RuntimeError(f"pagination limited for {path}: {err[:300]}")
            raise RuntimeError(f"GET {path} page {page} failed: {err[:500]}")
        data = json.loads(cp.stdout)
        if not isinstance(data, list):
            raise RuntimeError(f"expected list from {path}, got {type(data).__name__}")
        if not data:
            break
        out.extend(data)
        if len(data) < per_page:
            break
        page += 1
    return out


def gh_paged_object(path: str, key: str):
    out, page = [], 1
    sep = "&" if "?" in path else "?"
    while page <= 300:
        data = gh_json(f"{path}{sep}per_page=100&page={page}")
        items = data.get(key, []) if isinstance(data, dict) else []
        if not items:
            break
        out.extend(items)
        if len(items) < 100:
            break
        page += 1
    return out


def git(args: list[str], cwd: Path | None = None, git_dir: Path | None = None,
        check: bool = True, timeout: int = 1800):
    cmd = ["git"]
    if git_dir:
        cmd += ["--git-dir", str(git_dir)]
    cmd += args
    return run(cmd, cwd=cwd, check=check, timeout=timeout)


def wait_rate_limit() -> None:
    try:
        rate = gh_json("rate_limit")["resources"]["core"]
        remaining = rate.get("remaining", 0)
        if remaining >= 100:
            return
        reset = rate.get("reset", int(time.time()) + 300)
        wait_s = max(10, min(900, reset - int(time.time()) + 5))
        warnings.append(f"GitHub core API 配额较低，等待 {wait_s}s")
        log(f"rate limit low, waiting {wait_s}s")
        time.sleep(wait_s)
    except Exception as e:  # noqa: BLE001
        warnings.append(f"rate-limit preflight skipped: {e}")


def ensure_github_repo(upstream: dict) -> None:
    cp = gh(["repo", "view", TGT, "--json", "name,defaultBranchRef,isPrivate"], check=False)
    if cp.returncode == 0:
        info = json.loads(cp.stdout)
        log(f"target repo exists: {TGT} default={info.get('defaultBranchRef', {}).get('name')}")
        return
    desc = upstream.get("description") or "Complete read-only mirror and offline archive of " + UP
    log(f"creating public repo {TGT}")
    gh(["repo", "create", TGT, "--public", "--description", desc[:350]])
    time.sleep(2)

    try:
        topics = gh_json(f"repos/{UP}/topics").get("names", [])
        for topic in topics[:20]:
            gh(["repo", "edit", TGT, "--add-topic", topic], check=False)
        for topic in ("go", "golang", "excel", "xlsx", "spreadsheet", "mirror"):
            gh(["repo", "edit", TGT, "--add-topic", topic], check=False)
    except Exception as e:  # noqa: BLE001
        warnings.append(f"topics sync incomplete: {e}")

    homepage = upstream.get("homepage")
    if homepage:
        gh(["api", "-X", "PATCH", f"repos/{TGT}", "-f", f"homepage={homepage}"], check=False)


def fetch_or_clone() -> dict:
    upstream_url = f"https://github.com/{UP}.git"
    if not (BARE / "HEAD").exists():
        log("cloning full mirror")
        git(["clone", "--mirror", upstream_url, str(BARE)], timeout=3600)
    else:
        log("fetching upstream without prune")
        git(["remote", "set-url", "upstream", upstream_url], git_dir=BARE, check=False)
        git(["fetch", "upstream", "--tags"], git_dir=BARE, check=False, timeout=3600)
        git(["fetch", "upstream"], git_dir=BARE, check=False, timeout=3600)

    fsck = git(["fsck", "--full"], git_dir=BARE, check=False, timeout=1800)
    save_json(EXTRAS / "git-fsck.json", {
        "returncode": fsck.returncode,
        "output": (fsck.stdout + fsck.stderr)[-4000:]
    })
    if fsck.returncode != 0:
        critical.append("git fsck reported an error; see extras/git-fsck.json")

    if not (WORK / ".git").exists():
        # WORK 可能已包含上一轮生成的未跟踪元数据，因此不能直接 clone 到非空目录。
        # 初始化后把索引指向上游提交，再只检出已跟踪源码；未跟踪的 mirror/ 与 MIRROR.md 保留。
        WORK.mkdir(parents=True, exist_ok=True)
        git(["init"], cwd=WORK, timeout=300)
        git(["remote", "add", "origin", str(BARE)], cwd=WORK, check=False)
        git(["fetch", "origin"], cwd=WORK, timeout=1800)
        git(["symbolic-ref", "HEAD", "refs/heads/master"], cwd=WORK)
        git(["reset", "--mixed", "origin/master"], cwd=WORK, timeout=600)
        git(["checkout-index", "-a", "-f"], cwd=WORK, timeout=1800)
        log("initialized existing metadata directory as Git worktree")
    git(["config", "user.name", "Xihuan520"], cwd=WORK)
    git(["config", "user.email", "624015796@qq.com"], cwd=WORK)
    for sub in ("patches", "actions", "wiki", "attachments", "scripts"):
        (META / sub).mkdir(parents=True, exist_ok=True)

    target_url = f"https://github.com/{TGT}.git"
    remotes = git(["remote"], cwd=WORK).stdout.split()
    if "target" in remotes:
        git(["remote", "set-url", "target", target_url], cwd=WORK)
    else:
        git(["remote", "add", "target", target_url], cwd=WORK)

    bare_remotes = git(["remote"], git_dir=BARE).stdout.split()
    if "target" in bare_remotes:
        git(["remote", "set-url", "target", target_url], git_dir=BARE)
    else:
        git(["remote", "add", "target", target_url], git_dir=BARE)

    refs = local_refs(BARE)
    save_json(EXTRAS / "local-refs-before.json", refs)
    return refs


def local_refs(git_dir: Path) -> dict[str, dict]:
    cp = git(["for-each-ref", "--format=%(refname)%00%(objectname)%00%(objecttype)"],
             git_dir=git_dir)
    result = {}
    for line in cp.stdout.splitlines():
        parts = line.split("\0")
        if len(parts) >= 3:
            result[parts[0]] = {"sha": parts[1], "type": parts[2]}
    return result


def push_git_refs(refs: dict[str, dict], upstream: dict) -> None:
    default_branch = upstream.get("default_branch", "master")
    heads = sorted(k for k in refs if k.startswith("refs/heads/"))
    tags = sorted(k for k in refs if k.startswith("refs/tags/"))

    head_specs = [f"{r}:{r}" for r in heads]
    tag_specs = [f"{r}:{r}" for r in tags]
    for label, specs in (("heads", head_specs), ("tags", tag_specs)):
        if not specs:
            continue
        # 必须从裸仓库推送：普通工作树通常只有当前分支的本地引用。
        cp = git(["push", "--no-force", "target", *specs], git_dir=BARE,
                 check=False, timeout=3600)
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout)[-1000:]
            critical.append(f"push {label} failed without force: {detail}")
            log(f"ERROR push {label}: {detail[-300:]}")
        else:
            log(f"pushed/verified {len(specs)} {label}")

    # GitHub 不允许直接推送 refs/pull/*；将 PR 头和 merge 引用映射为普通分支。
    pr_specs = []
    for ref, info in refs.items():
        m = re.fullmatch(r"refs/pull/(\d+)/(head|merge)", ref)
        if not m:
            continue
        number, kind = m.groups()
        branch = f"pr/{number}" if kind == "head" else f"pr/{number}-merge"
        pr_specs.append((f"{ref}:refs/heads/{branch}", number))
    for i in range(0, len(pr_specs), 40):
        batch = [x[0] for x in pr_specs[i:i + 40]]
        cp = git(["push", "--no-force", "target", *batch], git_dir=BARE,
                 check=False, timeout=3600)
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout)[-1000:]
            critical.append(f"PR branch batch {i//40+1} failed: {detail}")
            log(f"ERROR PR batch {i//40+1}: {detail[-300:]}")
            break
    if pr_specs:
        log(f"pushed {len(pr_specs)} PR mapping branches")

    target_info = gh_json(f"repos/{TGT}")
    if target_info.get("default_branch") != default_branch and heads:
        cp = gh(["api", "-X", "PATCH", f"repos/{TGT}",
                 "-f", f"default_branch={default_branch}"], check=False)
        if cp.returncode == 0:
            log(f"default branch set to {default_branch}")
        else:
            detail = (cp.stderr or cp.stdout)[-700:]
            critical.append(f"set default branch failed: {detail}")
            log(f"ERROR default branch: {detail[-300:]}")


def mirror_wiki() -> dict:
    wiki_url = f"https://github.com/{UP}.wiki.git"
    status = {"enabled": True, "cloned": False, "pushed": False, "bundle": None}
    try:
        if not (WIKI / ".git").exists():
            cp = git(["clone", wiki_url, str(WIKI)], check=False, timeout=1200)
            if cp.returncode != 0:
                status.update(enabled=True, cloned=False,
                              error=(cp.stderr or cp.stdout)[-500:],
                              note="Wiki 功能可能开启但尚无提交，或当前不可访问；未伪造内容。")
                warnings.append("Wiki clone unavailable/empty")
                save_json(META / "wiki" / "wiki-status.json", status)
                return status
        else:
            git(["fetch", "--all", "--tags"], cwd=WIKI, check=False, timeout=1200)

        status["cloned"] = True
        sha = git(["rev-parse", "HEAD"], cwd=WIKI).stdout.strip()
        status["head"] = sha
        status["commit_count"] = int(git(["rev-list", "--count", "HEAD"], cwd=WIKI).stdout.strip())
        status["files"] = [str(p.relative_to(WIKI)) for p in WIKI.rglob("*")
                           if p.is_file() and ".git" not in p.parts]

        target_wiki = f"https://github.com/{TGT}.wiki.git"
        remotes = git(["remote"], cwd=WIKI).stdout.split()
        if "target-wiki" in remotes:
            git(["remote", "set-url", "target-wiki", target_wiki], cwd=WIKI)
        else:
            git(["remote", "add", "target-wiki", target_wiki], cwd=WIKI)
        cp = git(["push", "--no-force", "target-wiki",
                  "refs/heads/*:refs/heads/*", "refs/tags/*:refs/tags/*"],
                 cwd=WIKI, check=False, timeout=1200)
        if cp.returncode == 0:
            status["pushed"] = True
        else:
            status["push_error"] = (cp.stderr or cp.stdout)[-700:]
            warnings.append("target Wiki push failed; local Wiki remains archived")

        bundle = ARCH / f"excelize-wiki-{RUN_ID}.bundle"
        git(["bundle", "create", str(bundle), "--all"], cwd=WIKI, timeout=1200)
        git(["bundle", "verify", str(bundle)], cwd=WIKI, timeout=300)
        status["bundle"] = str(bundle)
        save_json(META / "wiki" / "wiki-status.json", status)
    except Exception as e:  # noqa: BLE001
        status["fatal"] = str(e)[:800]
        warnings.append(f"wiki archive incomplete: {e}")
        save_json(META / "wiki" / "wiki-status.json", status)
    return status


def archive_actions_and_patches() -> dict:
    result = {"actions_runs": 0, "artifacts": 0, "artifact_bytes": 0,
              "patches": 0, "diff_files": 0, "errors": []}
    try:
        runs = gh_paged_object(f"repos/{UP}/actions/runs", "workflow_runs")
        save_json(META / "actions" / "runs.json", runs)
        result["actions_runs"] = len(runs)
        for run in runs:
            rid = run.get("id")
            if not rid:
                continue
            try:
                arts = gh_json(f"repos/{UP}/actions/runs/{rid}/artifacts")
                save_json(META / "actions" / f"run-{rid}-artifacts.json", arts)
                for art in arts.get("artifacts", []):
                    aid = art.get("id")
                    if not aid:
                        continue
                    out = META / "actions" / f"{aid}-{re.sub(r'[^A-Za-z0-9._-]+', '_', art.get('name','artifact'))}.zip"
                    if not out.exists() or out.stat().st_size == 0:
                        gh(["api", f"repos/{UP}/actions/artifacts/{aid}/zip",
                            "--output", str(out)], timeout=1800)
                    result["artifacts"] += 1
                    result["artifact_bytes"] += out.stat().st_size
            except Exception as e:  # noqa: BLE001
                result["errors"].append(f"run {rid}: {str(e)[:300]}")
    except Exception as e:  # noqa: BLE001
        result["errors"].append(f"actions: {str(e)[:400]}")
        warnings.append("Actions metadata/artifacts incomplete; see actions-archive.json")

    pr_dir = META / "pulls"
    if pr_dir.exists():
        for jf in pr_dir.glob("*.json"):
            try:
                data = json.loads(jf.read_text(encoding="utf-8"))
                number = data.get("number")
                if not number:
                    continue
                for kind, ext in (("patch", "patch"), ("diff", "diff")):
                    out = META / "patches" / f"{number:04d}.{ext}"
                    if out.exists() and out.stat().st_size > 0:
                        continue
                    url = f"https://github.com/{UP}/pull/{number}.{ext}"
                    cp = run(["curl", "-fL", "--retry", "3", "--connect-timeout", "20",
                              "--max-time", "600", "-o", str(out), url], check=False)
                    if cp.returncode == 0 and out.exists() and out.stat().st_size > 0:
                        result["patches" if ext == "patch" else "diff_files"] += 1
                    else:
                        if out.exists() and out.stat().st_size == 0:
                            out.unlink()
                        result["errors"].append(f"PR #{number} .{ext} unavailable")
            except Exception as e:  # noqa: BLE001
                result["errors"].append(f"patch {jf.name}: {str(e)[:200]}")

    save_json(META / "actions-archive.json", result)
    return result


def archive_extra_api(upstream: dict) -> None:
    extras = {
        "repo.json": upstream,
        "parent.json": upstream.get("parent"),
        "branches.json": gh_paged(f"repos/{UP}/branches"),
        "forks.json": gh_paged(f"repos/{UP}/forks"),
        "contributors.json": gh_paged(f"repos/{UP}/contributors"),
        "languages.json": gh_json(f"repos/{UP}/languages"),
        "labels.json": gh_paged(f"repos/{UP}/labels"),
        "topics.json": gh_json(f"repos/{UP}/topics"),
    }
    for name, data in extras.items():
        save_json(EXTRAS / name, data)


def run_generic_metadata() -> dict:
    log("archiving issues/PR/comments/reviews/images")
    common = [sys.executable, str(GENERIC), "--up", UP, "--tgt", TGT,
              "--repo", REPO, "--dir", str(ROOT)]
    for stage in ("meta", "images", "docs"):
        cp = run(common + [stage], check=False, timeout=3600)
        if cp.returncode != 0:
            critical.append(f"generic {stage} failed: {(cp.stderr or cp.stdout)[-800:]}")
            raise RuntimeError(f"metadata stage {stage} failed")
    stats_file = META / "STATS.json"
    return json.loads(stats_file.read_text()) if stats_file.exists() else {}


def make_source_archives(refs: dict) -> list[dict]:
    files = []
    tag_names = sorted(
        r[len("refs/tags/"):] for r in refs
        if r.startswith("refs/tags/") and not r.endswith("^{}")
    )
    branch_names = sorted(
        r[len("refs/heads/"):] for r in refs if r.startswith("refs/heads/")
    )
    targets = [(f"tag-{n}", n) for n in tag_names]
    targets += [(f"branch-{n}", n) for n in branch_names]
    for label, ref in targets:
        safe = re.sub(r"[^A-Za-z0-9._-]+", "_", label)
        out = SRC / f"excelize-source-{safe}-{RUN_ID}.tar.gz"
        if not out.exists() or out.stat().st_size == 0:
            git(["archive", "--format=tar.gz", f"--prefix=excelize-{safe}/",
                 "-o", str(out), ref], git_dir=BARE, timeout=1800)
        run(["tar", "-tzf", str(out)], check=True, timeout=300)
        item = {"name": out.name, "path": str(out.relative_to(ROOT)),
                "size": out.stat().st_size, "sha256": sha256_file(out), "ref": ref}
        files.append(item)
        log(f"source archive {out.name} ({item['size']} bytes)")
    save_json(EXTRAS / "source-archives.json", files)
    return files


def commit_metadata_and_push() -> str:
    shutil.copy2(Path(__file__), META / "scripts" / "excelize_mirror.py")
    if RUN_SH.exists():
        shutil.copy2(RUN_SH, META / "scripts" / "run_excelize_mirror.sh")

    info = {
        "run_id": RUN_ID,
        "generated_at": RUN_TS,
        "upstream": UP,
        "target": TGT,
        "archive_tag": ARCH_TAG,
        "note": "Generated metadata and reproducible scripts; upstream source history is unchanged.",
    }
    save_json(META / "RUN-INFO.json", info)

    git(["add", "MIRROR.md", "mirror"], cwd=WORK, check=False)
    status = git(["status", "--porcelain"], cwd=WORK).stdout.strip()
    head = git(["rev-parse", "HEAD"], cwd=WORK).stdout.strip()
    if status:
        git(["commit", "-m", f"chore(mirror): archive Excelize metadata {RUN_ID}"],
            cwd=WORK, timeout=600)
        head = git(["rev-parse", "HEAD"], cwd=WORK).stdout.strip()
        cp = git(["push", "--no-force", "target", "HEAD:refs/heads/master"],
                 cwd=WORK, check=False, timeout=1800)
        if cp.returncode != 0:
            critical.append(f"metadata commit push failed: {(cp.stderr or cp.stdout)[-700:]}")
        else:
            log(f"metadata commit pushed {head}")
    else:
        log("no metadata changes to commit")

    # 独立归档标签只在本次运行创建；不移动、不覆盖任何既有标签。
    tag_cp = git(["tag", ARCH_TAG, head], cwd=WORK, check=False)
    if tag_cp.returncode == 0:
        git(["push", "--no-force", "target", ARCH_TAG], cwd=WORK, check=False, timeout=600)
    else:
        warnings.append(f"archive tag {ARCH_TAG} already exists locally; using existing tag")
    return head


def bundle_and_tar() -> tuple[Path, Path, dict]:
    target_url = f"https://github.com/{TGT}.git"
    remotes = git(["remote"], git_dir=BARE).stdout.split()
    if "target" in remotes:
        git(["remote", "set-url", "target", target_url], git_dir=BARE)
    else:
        git(["remote", "add", "target", target_url], git_dir=BARE)
    # 不带 +、不使用 --force：只允许快进更新；分叉时保留原引用并报告。
    fetch_cp = git([
        "fetch", "target",
        "refs/heads/*:refs/heads/*",
        "refs/tags/*:refs/tags/*",
    ], git_dir=BARE, check=False, timeout=1800)
    if fetch_cp.returncode != 0:
        critical.append("post-push bare fetch did not fully update: "
                        + (fetch_cp.stderr or fetch_cp.stdout)[-700:])

    bundle = ARCH / f"excelize-all-refs-{RUN_ID}.bundle"
    git(["bundle", "create", str(bundle), "--all"], git_dir=BARE, timeout=1800)
    git(["bundle", "verify", str(bundle)], git_dir=BARE, timeout=600)

    meta_tar = ARCH / f"excelize-mirror-metadata-{RUN_ID}.tar.gz"
    with tarfile.open(meta_tar, "w:gz") as tf:
        tf.add(META, arcname="excelize-mirror/mirror")
        tf.add(EXTRAS, arcname="excelize-mirror/extras")
        if WIKI.exists() and (WIKI / ".git").exists():
            tf.add(WIKI, arcname="excelize-mirror/wiki")
    return bundle, meta_tar, {
        "bundle": {"name": bundle.name, "size": bundle.stat().st_size,
                   "sha256": sha256_file(bundle)},
        "metadata_tar": {"name": meta_tar.name, "size": meta_tar.stat().st_size,
                         "sha256": sha256_file(meta_tar)},
    }


def verify_remote() -> dict:
    remote_out = run(["git", "ls-remote", f"https://github.com/{TGT}.git"], timeout=600).stdout
    remote = {}
    for line in remote_out.splitlines():
        sha, ref = line.split("\t", 1)
        if not ref.endswith("^{}"):
            remote[ref] = sha
    local = local_refs(BARE)
    mismatches, missing, extra = [], [], []
    for ref, item in local.items():
        if not (ref.startswith("refs/heads/") or ref.startswith("refs/tags/")):
            continue
        if ref not in remote:
            missing.append(ref)
        elif remote[ref] != item["sha"]:
            mismatches.append({"ref": ref, "local": item["sha"], "remote": remote[ref]})
    for ref, sha in remote.items():
        if ref.startswith(("refs/heads/", "refs/tags/")) and ref not in local:
            extra.append({"ref": ref, "sha": sha})

    result = {
        "checked_at": RUN_TS,
        "remote_refs": len(remote),
        "head_tag_refs_checked": sum(1 for r in local if r.startswith(("refs/heads/", "refs/tags/"))),
        "missing_on_remote": missing,
        "mismatches": mismatches,
        "remote_only_refs": extra,
        "ok": not (missing or mismatches),
    }
    save_json(ARCH / "remote-ref-verification.json", result)
    if not result["ok"]:
        critical.append(f"remote ref verification failed: {len(missing)} missing, {len(mismatches)} mismatched")
    return result


def make_report(upstream: dict, stats: dict, wiki: dict, actions: dict,
                source_files: list[dict], archive_info: dict, verify: dict,
                commit_sha: str) -> Path:
    attach_path = META / "attachments" / "manifest.jsonl"
    attach_total = attach_ok = attach_failed = 0
    if attach_path.exists():
        for line in attach_path.read_text(encoding="utf-8").splitlines():
            try:
                rec = json.loads(line)
                attach_total += 1
                attach_ok += int(bool(rec.get("ok")))
                attach_failed += int(not rec.get("ok"))
            except Exception:  # noqa: BLE001
                pass

    lines = [
        f"# Excelize 完整镜像报告（{RUN_ID}）",
        "",
        f"- 上游：https://github.com/{UP}",
        f"- 目标：https://github.com/{TGT}",
        f"- 归档 Release：https://github.com/{TGT}/releases/tag/{ARCH_TAG}",
        f"- 镜像提交：`{commit_sha}`",
        f"- 生成时间（UTC）：{RUN_TS}",
        "",
        "## 1. 仓库与 Git 引用",
        "",
        f"- 默认分支：`{upstream.get('default_branch')}`",
        f"- 上游大小：{upstream.get('size')} KB；License：{(upstream.get('license') or {}).get('spdx_id', '未知')}",
        f"- 分支：{sum(1 for r in local_refs(BARE) if r.startswith('refs/heads/'))}",
        f"- 标签：{sum(1 for r in local_refs(BARE) if r.startswith('refs/tags/') and not r.endswith('^{}'))}",
        f"- PR 映射分支：{sum(1 for r in local_refs(BARE) if r.startswith('refs/pull/'))}",
        f"- 标签源码包：{len(source_files)} 个（含全部 heads/tags）",
        f"- 远端引用校验：{'通过' if verify['ok'] else '存在差异/缺失'}；远端引用 {verify['remote_refs']} 条",
        "",
        "## 2. 协作、附件与 Wiki",
        "",
        f"- Issue/PR：{stats.get('threads', 0)}（Issue {stats.get('issues', 0)} / PR {stats.get('pulls', 0)}）",
        f"- 评论/评审/文件/提交 JSON：`mirror/issues`、`mirror/pulls`",
        f"- 图片或附件记录：{attach_total}，成功 {attach_ok}，失败 {attach_failed}",
        f"- PR patch/diff：{actions.get('patches', 0)}/{actions.get('diff_files', 0)}",
        f"- Actions runs：{actions.get('actions_runs', 0)}，工件 {actions.get('artifacts', 0)} 个 / {actions.get('artifact_bytes', 0)} 字节",
        f"- Wiki：{'已归档' if wiki.get('cloned') else '未取得'}；推送目标：{'是' if wiki.get('pushed') else '否'}",
        "",
        "## 3. 离线归档资产",
        "",
        f"- Git bundle：`{Path(archive_info['bundle']['name'])}`（{archive_info['bundle']['size']} 字节）",
        f"- 元数据 tar：`{Path(archive_info['metadata_tar']['name'])}`（{archive_info['metadata_tar']['size']} 字节）",
        "- 每个分支/标签的可复核源码 tar.gz 均在本 Release；SHA256 见 `SHA256SUMS.txt`。",
        "",
        "## 4. 完整性与限制",
        "",
    ]
    if warnings:
        lines += ["### 警告（不影响已成功下载的资产）", ""]
        lines += [f"- {x}" for x in warnings[:100]]
    else:
        lines += ["- 无脚本级警告。"]
    lines += [""]
    if critical:
        lines += ["### 未解决的关键问题", ""]
        lines += [f"- {x}" for x in critical[:100]]
    else:
        lines += ["- Git 推送、bundle、源码归档和远端 SHA 校验未发现关键错误。"]
    lines += [
        "",
        "## 5. 复跑方式",
        "",
        "```bash",
        "RUN_ID=next-run bash mirror/scripts/run_excelize_mirror.sh",
        "```",
        "",
        "脚本只新增或按字节跳过；不执行 force push、prune、删除标签/分支/Release 或覆盖异名附件。",
        "上游为 fork，原始项目信息保留在 `extras/repo.json` 与 `extras/parent.json`；未把上游未来新增提交伪装成本次归档。",
        "",
    ]
    report = ARCH / f"excelize-mirror-report-{RUN_ID}.md"
    report.write_text("\n".join(lines), encoding="utf-8")
    return report


def stage_assets(report: Path, release_notes: Path) -> None:
    # 只收集本次运行的顶层报告/清单；pre-run-mirror 等子目录由元数据 tar 统一归档，
    # 避免把同一批 JSON 以扁平文件名重复上传。
    candidates = [fp for fp in ARCH.iterdir() if fp.is_file()]
    # 分支/标签源码包位于独立的 source/ 目录，必须显式纳入 Release 资产。
    candidates.extend(SRC.glob(f"*{RUN_ID}.tar.gz"))
    for fp in candidates:
        if fp.name == "SHA256SUMS.txt":
            continue
        dst = ASSETS / fp.name
        if dst.exists():
            # 同一次运行的重跑不应覆盖历史；保留冲突文件。
            dst = ASSETS / f"{fp.stem}.conflict-{int(time.time())}{fp.suffix}"
        try:
            os.link(fp, dst)
        except OSError:
            shutil.copy2(fp, dst)
    release_notes.write_text(
        f"Excelize 完整镜像离线归档 {RUN_ID}\n\n"
        f"目标仓库：https://github.com/{TGT}\n\n"
        "包含全量 Git 引用 bundle、Issue/PR/评论/评审元数据、Wiki、分支与标签源码包、"
        "附件清单、校验和及本次运行报告。\n\n"
        "本 Release 为自动生成的离线快照；后续运行使用独立时间戳标签，不删除历史 Release 资产。\n",
        encoding="utf-8"
    )
    if not (ASSETS / release_notes.name).exists():
        os.link(release_notes, ASSETS / release_notes.name)

    sums = []
    for fp in sorted(ASSETS.iterdir()):
        if fp.is_file() and fp.name != "SHA256SUMS.txt":
            sums.append(f"{sha256_file(fp)}  {fp.name}")
    (ASSETS / "SHA256SUMS.txt").write_text("\n".join(sums) + "\n", encoding="utf-8")


def create_release_and_upload() -> dict:
    notes = ARCH / f"RELEASE-NOTES-{RUN_ID}.md"
    if not notes.exists():
        notes.write_text(f"Excelize offline archive {RUN_ID}\n", encoding="utf-8")
    gh(["release", "create", ARCH_TAG, "--repo", TGT,
        "--title", f"Excelize 完整镜像归档 {RUN_ID}",
        "--notes-file", str(notes), "--prerelease"], timeout=600)

    remote = gh_json(f"repos/{TGT}/releases/tags/{ARCH_TAG}")
    existing = {a["name"]: a for a in remote.get("assets", [])}
    uploads, skipped, conflicts = [], [], []
    for fp in sorted(ASSETS.iterdir()):
        if not fp.is_file():
            continue
        old = existing.get(fp.name)
        if old and old.get("size") == fp.stat().st_size:
            skipped.append(fp.name)
            continue
        if old and old.get("size") != fp.stat().st_size:
            conflict = ASSETS / f"{fp.stem}.different-{old.get('id')}{fp.suffix}"
            if not conflict.exists():
                shutil.copy2(fp, conflict)
            fp = conflict
            conflicts.append(fp.name)
        cp = gh(["release", "upload", ARCH_TAG, str(fp), "--repo", TGT], check=False, timeout=3600)
        if cp.returncode != 0:
            critical.append(f"upload {fp.name} failed: {(cp.stderr or cp.stdout)[-500:]}")
        else:
            uploads.append(fp.name)

    final = gh_json(f"repos/{TGT}/releases/tags/{ARCH_TAG}")
    save_json(ARCH / "release-remote.json", final)
    result = {
        "release_id": final.get("id"),
        "release_url": final.get("html_url"),
        "uploaded": uploads,
        "skipped_same_size": skipped,
        "conflicts_preserved": conflicts,
        "asset_count": len(final.get("assets", [])),
    }
    save_json(ARCH / "upload-result.json", result)
    return result


def post_upload_verify(upload_result: dict, source_files: list[dict]) -> dict:
    rel = gh_json(f"repos/{TGT}/releases/{upload_result['release_id']}")
    remote_assets = {a["name"]: a for a in rel.get("assets", [])}
    checks = []
    for fp in sorted(ASSETS.iterdir()):
        if not fp.is_file() or fp.name == "SHA256SUMS.txt":
            continue
        a = remote_assets.get(fp.name)
        ok = bool(a and a.get("size") == fp.stat().st_size)
        digest = (a or {}).get("digest") or ""
        if digest.startswith("sha256:"):
            ok = ok and digest.split(":", 1)[1] == sha256_file(fp)
        checks.append({"name": fp.name, "local_size": fp.stat().st_size,
                       "remote_size": (a or {}).get("size"), "ok": ok})
    missing = [x["name"] for x in checks if not x["ok"]]
    result = {
        "verified_at": RUN_TS,
        "release_url": upload_result["release_url"],
        "asset_checks": checks,
        "missing_or_size_mismatch": missing,
        "ok": not missing,
    }
    save_json(ARCH / "post-upload-verification.json", result)
    md = [
        f"# 上传后校验（{RUN_ID}）", "",
        f"- Release：{upload_result['release_url']}",
        f"- 远端资产：{result['asset_count'] if 'asset_count' in result else len(remote_assets)}",
        f"- 校验失败：{len(missing)}", "",
    ]
    if missing:
        md += ["## 失败文件", ""] + [f"- {x}" for x in missing]
    else:
        md += ["所有已检查资产的字节数一致；GitHub 提供 SHA256 digest 时也已比对。"]
    (ARCH / "POST-UPLOAD-VERIFICATION.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    if missing:
        critical.append(f"{len(missing)} release assets failed post-upload verification")
    return result


def main() -> int:
    wait_rate_limit()
    upstream = gh_json(f"repos/{UP}")
    save_json(EXTRAS / "upstream-repo.json", upstream)
    ensure_github_repo(upstream)
    refs = fetch_or_clone()
    archive_extra_api(upstream)
    push_git_refs(refs, upstream)
    wiki = mirror_wiki()

    # 重跑前用硬链接保留上一轮元数据；即使生成器覆盖同名 JSON，旧内容仍可追溯。
    pre_snapshot = ARCH / "pre-run-mirror"
    if META.exists() and any(META.iterdir()):
        try:
            shutil.copytree(META, pre_snapshot, dirs_exist_ok=True, copy_function=os.link)
        except OSError:
            shutil.copytree(META, pre_snapshot, dirs_exist_ok=True, copy_function=shutil.copy2)
        log(f"preserved pre-run metadata snapshot: {pre_snapshot}")

    stats = run_generic_metadata()
    actions = archive_actions_and_patches()
    source_files = make_source_archives(refs)
    commit_sha = commit_metadata_and_push()
    bundle, meta_tar, archive_info = bundle_and_tar()
    verify = verify_remote()
    report = make_report(upstream, stats, wiki, actions, source_files,
                        archive_info, verify, commit_sha)
    notes = ARCH / f"RELEASE-NOTES-{RUN_ID}.md"
    stage_assets(report, notes)
    upload_result = create_release_and_upload()
    post = post_upload_verify(upload_result, source_files)

    state = {
        "run_id": RUN_ID,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "upstream": UP,
        "target": TGT,
        "archive_tag": ARCH_TAG,
        "commit": commit_sha,
        "stats": stats,
        "wiki": wiki,
        "actions": actions,
        "source_count": len(source_files),
        "archive_info": archive_info,
        "remote_verification": verify,
        "upload": upload_result,
        "post_upload": post,
        "warnings": warnings,
        "critical": critical,
        "report": str(report),
    }
    save_json(ROOT / "latest-state.json", state)
    save_json(ARCH / "STATE.json", state)
    (LOGS / "latest-run.txt").write_text(RUN_ID + "\n", encoding="utf-8")
    print(json.dumps({"run_id": RUN_ID, "release": upload_result["release_url"],
                      "commit": commit_sha, "critical": critical,
                      "warnings": len(warnings)}, ensure_ascii=False, indent=2))
    if critical:
        print("CRITICAL:", file=sys.stderr)
        for x in critical:
            print(f"- {x}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as e:  # noqa: BLE001
        err = ARCH / "ERROR.txt"
        err.parent.mkdir(parents=True, exist_ok=True)
        err.write_text(f"{datetime.now(timezone.utc).isoformat()}\n{repr(e)}\n", encoding="utf-8")
        print(f"FATAL: {e}", file=sys.stderr)
        raise
