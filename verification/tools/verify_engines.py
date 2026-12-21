#!/usr/bin/env python3
"""Engine runners, toolchain snapshot, and process-group/RSS watchdog for verify.py."""

from __future__ import annotations

import hashlib, json, os, re, shutil, signal, subprocess, tempfile, threading, time, tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SUPPORTED_ENGINES = frozenset({"kani", "miri", "verus"})

RE_KANI_HARNESS = re.compile(r"Checking harness\s+(\S+)\.\.\.")
RE_KANI_STATUS = re.compile(r"VERIFICATION:-\s*(SUCCESSFUL|FAILED)")
RE_KANI_FAILED_CHECK = re.compile(r"Status:\s*FAILURE\s*\n\s*(?:-\s*)?Description:\s*(.+)")
RE_MIRI_UNSUPPORTED = re.compile(r"unsupported operation:|can't call foreign function|inline assembly is not supported", re.IGNORECASE)
RE_MIRI_UB = re.compile(r"error:\s*Undefined Behavior:|Undefined Behavior:", re.IGNORECASE)
RE_BUILD_ERROR = re.compile(r"error:\s*could not compile|aborting due to\s+\d+\s+previous error", re.IGNORECASE)
RE_TEST_FAILED = re.compile(r"test result:\s*FAILED\.", re.IGNORECASE)
RE_PROP_TAG = re.compile(r"\[PROP:([A-Za-z0-9_.-]+)\]")
RE_VERUS_FN_SPAN = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)\b")


@dataclass(frozen=True)
class ToolchainSnapshot:
    rustc: str
    kani: str
    kani_caps: frozenset[str]
    miri: str
    verus_bin: str
    verus: str
    digest: str
    native_lib_versions: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class EngineRun:
    engine: str
    execution_status: str  # "OK" | "PARTIAL_FAIL" | "UNKNOWN" | "UNSUPPORTED" | "TOOL_ERROR" | "NOT_RUN" | "TESTED" | "PROVED" | "BUILD_ERROR" | "COUNTEREXAMPLE" | "MISSING_OBLIGATION"
    targets: dict[str, str] = field(default_factory=dict)
    duplicate_targets: frozenset[str] = frozenset()
    target_failures: dict[str, list[str]] = field(default_factory=dict)
    tail: str = ""


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env.pop("DOCS_RS", None)
    if extra:
        env.update(extra)
    return env


def _collect_native_lib_versions(root: Path) -> dict[str, str]:
    policy_path = root / "verification" / "policy.toml"
    if not policy_path.is_file() or not shutil.which("pkg-config"):
        return {}
    try:
        policy = tomllib.loads(policy_path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    libs = policy.get("pkg_config_libs")
    if not isinstance(libs, list):
        return {}
    versions: dict[str, str] = {}
    env = _clean_env()
    for lib in libs:
        if not isinstance(lib, str) or not lib.strip():
            continue
        name = lib.strip()
        proc = subprocess.run(
            ["pkg-config", "--modversion", name],
            cwd=str(root),
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            versions[name] = proc.stdout.strip()
    return versions


def _collect_toolchain(root: Path, requested_engines: set[str] | None = None, *, miri_toolchain: str = "nightly") -> ToolchainSnapshot:
    req = requested_engines if requested_engines is not None else set(SUPPORTED_ENGINES)
    env = _clean_env()
    rustc = subprocess.run(["rustc", "--version"], cwd=str(root), capture_output=True, text=True, env=env, check=False).stdout.strip()
    kani_ver = ""
    kani_caps: set[str] = set()
    if "kani" in req and (shutil.which("cargo-kani") or shutil.which("kani")):
        kv = subprocess.run(["cargo", "kani", "--version"], cwd=str(root), capture_output=True, text=True, env=env, check=False)
        kh = subprocess.run(["cargo", "kani", "--help"], cwd=str(root), capture_output=True, text=True, env=env, check=False)
        kani_ver = (kv.stdout or kv.stderr).strip()
        htxt = kh.stdout + "\n" + kh.stderr
        kani_caps = {f for f in ("function-contracts", "loop-contracts", "concrete-playback", "harness-timeout") if f in htxt}
    miri_ver = ""
    if "miri" in req:
        mp = subprocess.run(["cargo", f"+{miri_toolchain}", "miri", "--version"], cwd=str(root), capture_output=True, text=True, env=env, check=False)
        miri_ver = (mp.stdout or mp.stderr).strip() if mp.returncode == 0 else ""
    verus_bin, verus_ver = "", ""
    if "verus" in req:
        verus_cli = shutil.which("verus")
        cargo_verus = shutil.which("cargo-verus")
        if verus_cli:
            vp = subprocess.run([verus_cli, "--version"], cwd=str(root), capture_output=True, text=True, env=env, check=False)
            verus_ver = (vp.stdout or vp.stderr).strip()
            verus_bin = "verus"
        elif cargo_verus:
            verus_bin = "cargo-verus"
            verus_ver = "cargo-verus"
    native_libs = _collect_native_lib_versions(root)
    digest_parts = [rustc, kani_ver, miri_ver, verus_ver]
    if native_libs:
        digest_parts.append("\n".join(f"{k}={native_libs[k]}" for k in sorted(native_libs)))
    digest = hashlib.sha256("\n".join(digest_parts).encode("utf-8")).hexdigest()
    return ToolchainSnapshot(rustc, kani_ver, frozenset(kani_caps), miri_ver, verus_bin, verus_ver, digest, native_libs)


def _pgid_rss_kb(pgid: int) -> int:
    try:
        res = subprocess.run(["ps", "-eo", "pgid=,rss="], capture_output=True, text=True, timeout=2, check=False)
    except (OSError, subprocess.SubprocessError):
        return 0
    if res.returncode != 0:
        return 0
    total = 0
    for line in res.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2:
            try:
                if int(parts[0]) == pgid:
                    total += int(parts[1])
            except ValueError:
                continue
    return total


def _kill_process_group(pgid: int) -> None:
    try:
        os.killpg(pgid, signal.SIGTERM)
    except (ProcessLookupError, OSError):
        return
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and _pgid_rss_kb(pgid) > 0:
        time.sleep(0.05)
    try:
        os.killpg(pgid, signal.SIGKILL)
    except (ProcessLookupError, OSError):
        pass


def _run_guarded_process_group(
    cmd: list[str],
    *,
    cwd: Path,
    timeout_sec: int,
    max_rss_mb: int,
    env: dict[str, str] | None = None,
) -> tuple[int | None, str, str, str | None]:
    proc = subprocess.Popen(
        cmd,
        cwd=str(cwd),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        start_new_session=True,
    )
    pgid = proc.pid
    out_chunks: list[str] = []
    err_chunks: list[str] = []

    def _drain(stream: Any, sink: list[str]) -> None:
        try:
            data = stream.read()
            if data:
                sink.append(data)
        except Exception:
            pass

    t_out = threading.Thread(target=_drain, args=(proc.stdout, out_chunks), daemon=True)
    t_err = threading.Thread(target=_drain, args=(proc.stderr, err_chunks), daemon=True)
    t_out.start()
    t_err.start()

    deadline = time.monotonic() + max(1, int(timeout_sec))
    max_rss_kb = max(1, int(max_rss_mb)) * 1024
    guard_err: str | None = None
    try:
        while proc.poll() is None:
            if time.monotonic() >= deadline:
                guard_err = f"TIMEOUT_KILLED: exceeded {timeout_sec}s wall-clock limit"
                _kill_process_group(pgid)
                break
            rss_kb = _pgid_rss_kb(pgid)
            if rss_kb > max_rss_kb:
                guard_err = f"RSS_LIMIT_KILLED: process group reached {rss_kb // 1024} MB (limit {max_rss_mb} MB)"
                _kill_process_group(pgid)
                break
            time.sleep(0.2)
    finally:
        _kill_process_group(pgid)
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            pass
        t_out.join(timeout=2)
        t_err.join(timeout=2)
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass

    return proc.returncode, "".join(out_chunks), "".join(err_chunks), guard_err


def _parse_kani_sections(
    combined: str,
    *,
    default_crate: str = "",
) -> tuple[dict[str, str], dict[str, list[str]], set[str]]:
    targets: dict[str, str] = {}
    failures: dict[str, list[str]] = {}
    duplicates: set[str] = set()
    matches = list(RE_KANI_HARNESS.finditer(combined))
    for i, m in enumerate(matches):
        raw_name = m.group(1)
        full_name = (
            f"{default_crate}::{raw_name}"
            if (default_crate and not raw_name.startswith(f"{default_crate}::"))
            else raw_name
        )
        start = m.end()
        end = matches[i + 1].start() if i + 1 < len(matches) else len(combined)
        chunk = combined[start:end]
        st_m = RE_KANI_STATUS.search(chunk)
        if not st_m:
            continue
        st = st_m.group(1)
        if full_name in targets:
            duplicates.add(full_name)
            continue
        targets[full_name] = st
        if st == "FAILED":
            failures[full_name] = [d.strip().strip('"') for d in RE_KANI_FAILED_CHECK.findall(chunk)]
    return targets, failures, duplicates


def _run_kani_batch(
    cwd: Path,
    tc: ToolchainSnapshot,
    inv: Any,
    *,
    harness: str | None = None,
    timeout_sec: int = 180,
    harness_timeout_sec: int = 60,
    max_rss_mb: int = 4096,
    env_extra: dict[str, str] | None = None,
) -> EngineRun:
    if not tc.kani:
        return EngineRun("kani", "TOOL_ERROR", tail="cargo-kani not installed")
    missing = []
    if inv.need_fn_contracts and "function-contracts" not in tc.kani_caps:
        missing.append("function-contracts")
    if inv.need_loop_contracts and "loop-contracts" not in tc.kani_caps:
        missing.append("loop-contracts")
    if missing:
        return EngineRun("kani", "UNSUPPORTED", tail=f"Missing Kani capabilities: {', '.join(missing)}")

    cmd = ["cargo", "kani"]
    if "concrete-playback" in tc.kani_caps:
        cmd.extend(["-Z", "concrete-playback", "--concrete-playback=print"])
    if inv.need_fn_contracts:
        cmd.extend(["-Z", "function-contracts"])
    if inv.need_loop_contracts:
        cmd.extend(["-Z", "loop-contracts"])
    if "harness-timeout" in tc.kani_caps and harness_timeout_sec > 0:
        cmd.extend(["-Z", "unstable-options", "--harness-timeout", f"{harness_timeout_sec}s"])
    default_crate = inv.crate_names[0] if len(inv.crate_names) == 1 else ""
    if harness:
        kani_h = harness[len(default_crate) + 2 :] if (default_crate and harness.startswith(f"{default_crate}::")) else harness
        cmd.extend(["--harness", kani_h])

    try:
        rc, out, err, guard_err = _run_guarded_process_group(
            cmd, cwd=cwd, timeout_sec=timeout_sec, max_rss_mb=max_rss_mb, env=_clean_env(env_extra)
        )
    except OSError as exc:
        return EngineRun("kani", "TOOL_ERROR", tail=f"Failed to execute Kani: {exc}")

    combined = out + "\n" + err
    if guard_err:
        return EngineRun("kani", "UNKNOWN", tail=f"Kani {guard_err}\n{combined[-1200:]}")

    targets, failures, duplicates = _parse_kani_sections(combined, default_crate=default_crate)
    if duplicates:
        return EngineRun("kani", "AMBIGUOUS_TARGET", targets=targets, duplicate_targets=frozenset(duplicates), target_failures=failures, tail=f"Duplicate normalized Kani target IDs: {sorted(duplicates)}\n{combined[-1500:]}")
    if not targets:
        if RE_BUILD_ERROR.search(combined):
            return EngineRun("kani", "BUILD_ERROR", tail=combined[-2000:])
        return EngineRun("kani", "TOOL_ERROR", tail=combined[-2000:])
    if any(v == "FAILED" for v in targets.values()):
        return EngineRun("kani", "PARTIAL_FAIL", targets=targets, target_failures=failures, tail=combined[-2000:])
    if rc != 0:
        return EngineRun("kani", "TOOL_ERROR", targets=targets, target_failures=failures, tail=combined[-2000:])
    return EngineRun("kani", "OK", targets=targets, tail=combined[-1200:])


def _classify_miri_output(rc: int | None, combined: str, guard_err: str | None, expected_tests: list[str] | None = None) -> str:
    if guard_err:
        return "UNKNOWN"
    if RE_MIRI_UNSUPPORTED.search(combined):
        return "MIRI_UNSUPPORTED"
    if RE_MIRI_UB.search(combined):
        return "COUNTEREXAMPLE"
    if rc != 0:
        if RE_BUILD_ERROR.search(combined):
            return "BUILD_ERROR"
        if RE_TEST_FAILED.search(combined):
            return "TEST_FAILURE"
        return "TOOL_ERROR"
    summary_matches = re.findall(
        r"test result:\s*ok\.\s*(\d+)\s+passed;\s*(\d+)\s+failed;(?:[^;\n]*?(\d+)\s+ignored;)?",
        combined,
    )
    if not summary_matches:
        return "TOOL_ERROR"
    passed = sum(int(m[0]) for m in summary_matches)
    failed = sum(int(m[1]) for m in summary_matches)
    ignored = sum(int(m[2]) for m in summary_matches if m[2])
    if failed > 0:
        return "TEST_FAILURE"
    if ignored > 0:
        return "MISSING_OBLIGATION"
    if passed == 0:
        return "MISSING_OBLIGATION" if expected_tests else "TOOL_ERROR"
    if expected_tests:
        for name in expected_tests:
            pat = re.compile(rf"^test\s+{re.escape(name)}\s+\.\.\.\s+ok$", re.MULTILINE)
            if not pat.search(combined):
                return "MISSING_OBLIGATION"
        if passed < len(expected_tests):
            return "MISSING_OBLIGATION"
    return "TESTED"


def _run_miri_batch(
    cwd: Path,
    tc: ToolchainSnapshot,
    *,
    miri_filter: str | None = None,
    expected_tests: list[str] | None = None,
    seeds: tuple[int, ...] = (0, 42),
    timeout_sec: int = 180,
    max_rss_mb: int = 4096,
    miri_toolchain: str = "nightly",
) -> EngineRun:
    if not tc.miri:
        return EngineRun("miri", "TOOL_ERROR", tail=f"cargo +{miri_toolchain} miri not installed")
    cmd = ["cargo", f"+{miri_toolchain}", "miri", "test"]
    if miri_filter:
        cmd.extend(["--lib", "--", miri_filter])
    last_tail = ""
    for seed in seeds:
        env = _clean_env({"MIRIFLAGS": f"-Zmiri-seed={seed}"})
        rc, out, err, guard_err = _run_guarded_process_group(
            cmd, cwd=cwd, timeout_sec=timeout_sec, max_rss_mb=max_rss_mb, env=env
        )
        combined = out + "\n" + err
        last_tail = combined[-1500:]
        st = _classify_miri_output(rc, combined, guard_err, expected_tests=expected_tests)
        if st != "TESTED":
            return EngineRun("miri", st, tail=last_tail)
    return EngineRun("miri", "TESTED", tail=last_tail)


def _extract_json_object(raw: str) -> dict[str, Any] | None:
    stripped = raw.strip()
    if not stripped:
        return None
    try:
        obj = json.loads(stripped)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        pass
    start = stripped.find("{")
    end = stripped.rfind("}")
    if start == -1 or end <= start:
        return None
    try:
        obj = json.loads(stripped[start : end + 1])
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        return None


def _extract_verus_failure_details(err_text: str) -> list[str]:
    details: list[str] = []
    for line in err_text.splitlines():
        s = line.strip()
        if s.startswith("error:") or "[PROP:" in s:
            details.append(s)
        elif "|" in line and ("&&&" in s or "==" in s or "failed this postcondition" in s):
            details.append(s)
        else:
            m = RE_VERUS_FN_SPAN.search(s)
            if m and ("|" in line or "-->" in line):
                details.append(f"fn {m.group(1)}")
        if len(details) >= 12:
            break
    return details


def _run_verus_batch(
    cwd: Path,
    tc: ToolchainSnapshot,
    *,
    verus_entry: str | None = None,
    expected_symbols: list[str] | None = None,
    timeout_sec: int = 180,
    max_rss_mb: int = 4096,
) -> EngineRun:
    if not tc.verus_bin:
        return EngineRun("verus", "TOOL_ERROR", tail="Verus required by obligation but not installed")
    entry = verus_entry or ("src/lib.rs" if (cwd / "src" / "lib.rs").is_file() else "src/main.rs")
    entry_path = _resolve_isolated_mutant_path(cwd, entry)
    if entry_path is None:
        return EngineRun("verus", "MISSING_OBLIGATION", tail=f"Verus entry not found or unsafe path: {entry}")
    cmd = ["verus", "--crate-type=lib", "--output-json", entry]
    try:
        rc, out, err, guard_err = _run_guarded_process_group(
            cmd, cwd=cwd, timeout_sec=timeout_sec, max_rss_mb=max_rss_mb, env=_clean_env()
        )
    except OSError as exc:
        return EngineRun("verus", "TOOL_ERROR", tail=f"Failed to execute Verus: {exc}")

    combined = (out + "\n" + err).strip()
    if guard_err:
        return EngineRun("verus", "UNKNOWN", tail=f"Verus {guard_err}\n{combined[-1200:]}")

    payload = _extract_json_object(out)
    if payload is None:
        payload = _extract_json_object(err)
    if payload is None:
        st = "BUILD_ERROR" if rc != 0 else "TOOL_ERROR"
        return EngineRun("verus", st, tail=f"Verus emitted no parseable JSON output\n{combined[-1500:]}")

    vr = payload.get("verification-results")
    if not isinstance(vr, dict):
        return EngineRun("verus", "TOOL_ERROR", tail=f"Verus JSON missing verification-results\n{combined[-1500:]}")
    func_details = payload.get("func-details")
    func_keys = list(func_details.keys()) if isinstance(func_details, dict) else []
    targets = {k: "VERIFIED" for k in func_keys}
    vir_err = bool(vr.get("encountered-vir-error"))
    enc_err = bool(vr.get("encountered-error"))
    errors_cnt = int(vr.get("errors") or 0)
    verified_cnt = int(vr.get("verified") or 0)
    success = bool(vr.get("success"))

    if rc != 0 or not success or enc_err or errors_cnt > 0:
        if vir_err and errors_cnt == 0:
            return EngineRun("verus", "BUILD_ERROR", targets=targets, tail=combined[-1800:])
        if errors_cnt > 0:
            fail_lines = _extract_verus_failure_details(err or out)
            return EngineRun(
                "verus",
                "COUNTEREXAMPLE",
                targets=targets,
                target_failures={"__verus__": fail_lines},
                tail=combined[-1800:],
            )
        return EngineRun("verus", "BUILD_ERROR", targets=targets, tail=combined[-1800:])

    if verified_cnt < 1:
        return EngineRun("verus", "MISSING_OBLIGATION", targets=targets, tail=f"Verus verified=0\n{combined[-1200:]}")

    if expected_symbols:
        missing_syms: list[str] = []
        for sym in expected_symbols:
            matches = [k for k in func_keys if k == sym or k.endswith("::" + sym)]
            if len(matches) != 1:
                missing_syms.append(sym)
        if missing_syms:
            return EngineRun(
                "verus",
                "MISSING_OBLIGATION",
                targets=targets,
                tail=f"Missing or ambiguous Verus symbols: {missing_syms}; saw={sorted(func_keys)[:30]}",
            )

    return EngineRun("verus", "PROVED", targets=targets, tail=combined[-1200:])


def _resolve_target_key(requested: str, candidates: dict[str, Any]) -> tuple[str | None, str | None]:
    """Resolve requested harness name against qualified keys. Fail closed on ambiguity."""
    if requested in candidates:
        return requested, None
    suffix_matches = [k for k in candidates if k.endswith("::" + requested)]
    if len(suffix_matches) == 1:
        return suffix_matches[0], None
    if len(suffix_matches) > 1:
        return None, "AMBIGUOUS_TARGET"
    return None, "MISSING_OBLIGATION"


def _resolve_isolated_mutant_path(copy_root: Path, rel_file: str) -> Path | None:
    """Strictly confine mutation target path inside copy_root; reject absolute, .., and symlinks."""
    if not rel_file or os.path.isabs(rel_file):
        return None
    p_rel = Path(rel_file)
    if any(part in ("..", "") for part in p_rel.parts):
        return None
    base_res = copy_root.resolve()
    cur = copy_root
    for part in p_rel.parts:
        cur = cur / part
        if cur.is_symlink():
            return None
    if not cur.is_file():
        return None
    try:
        cur.resolve().relative_to(base_res)
    except ValueError:
        return None
    return cur


def _extract_property_ids(descriptions: list[str]) -> set[str]:
    ids: set[str] = set()
    for desc in descriptions:
        for m in RE_PROP_TAG.finditer(desc):
            ids.add(m.group(1))
    return ids


def _copy_isolated_snapshot(root: Path, copy_root: Path) -> None:
    def _ignore(dirpath: str, names: list[str]) -> set[str]:
        dp = Path(dirpath)
        ignored: set[str] = set()
        for nm in names:
            if nm in {"target", ".git", "node_modules", "artifacts", "__pycache__"}:
                ignored.add(nm)
                continue
            child = dp / nm
            if dp == root and child.is_file():
                if (nm.startswith("output") and nm.endswith((".mp4", ".flv", ".jpg"))) or nm == "test.mp4":
                    ignored.add(nm)
            if dp == root / "examples" and child.is_dir() and (child / "Cargo.toml").is_file():
                ignored.add(nm)
        return ignored

    shutil.copytree(root, copy_root, symlinks=True, ignore=_ignore)


def _run_mutations(
    root: Path,
    obligation_id: str,
    target_symbol: str,
    mutation_file: Path,
    tc: ToolchainSnapshot,
    inv: Any,
    baseline_targets: set[str],
    *,
    verus_entry: str | None = None,
    timeout_sec: int,
    harness_timeout_sec: int,
    max_rss_mb: int,
    kani_runner: Any = None,
    verus_runner: Any = None,
) -> dict[str, Any]:
    raw = json.loads(mutation_file.read_text(encoding="utf-8"))
    mutants = raw.get("mutations") if isinstance(raw, dict) else []
    report: dict[str, Any] = {"required": len(mutants) if isinstance(mutants, list) else 0, "killed": 0, "unattributed_failure": 0, "survived": 0, "invalid_mutant": 0, "unknown": 0, "details": []}
    if not isinstance(mutants, list) or not mutants:
        report["invalid_mutant"] = 1
        report["details"].append({"status": "INVALID_MUTANT", "reason": "mutation spec declares zero mutants"})
        return report
    baseline_map = {k: True for k in baseline_targets}
    with tempfile.TemporaryDirectory(prefix="fv_mut_target_") as shared_target_td:
        shared_env = {"CARGO_TARGET_DIR": shared_target_td}
        for m in mutants:
            if not isinstance(m, dict):
                report["invalid_mutant"] += 1
                report["details"].append({"status": "INVALID_MUTANT", "reason": "malformed mutant entry"})
                continue
            mid = str(m.get("id") or "").strip()
            engine = str(m.get("engine") or "kani").strip().lower()
            rel_file = str(m.get("file") or "").strip()
            target = str(m.get("target") or "")
            replacement = str(m.get("replacement") or "")
            harness = str(m.get("harness") or "").strip()
            expected_prop = str(m.get("expected_property") or "").strip()
            base_entry = {"mutation_id": mid or "<missing>", "engine": engine, "obligation_id": obligation_id, "target_symbol": target_symbol, "harness": harness or None, "expected_property": expected_prop or None}
            if engine not in ("kani", "verus"):
                report["invalid_mutant"] += 1
                report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": f"unsupported mutant engine {engine!r}"})
                continue
            if not mid or not expected_prop or not rel_file or not target or (engine == "kani" and not harness):
                report["invalid_mutant"] += 1
                report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": "missing mandatory mutant fields"})
                continue
            base_key: str | None = None
            if engine == "kani":
                base_key, base_err = _resolve_target_key(harness, baseline_map)
                if base_err or base_key is None:
                    report["invalid_mutant"] += 1
                    report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": f"no unique passing baseline target ({base_err})"})
                    continue

            with tempfile.TemporaryDirectory(prefix="fv_mut_") as td:
                copy_root = Path(td) / "repo"
                _copy_isolated_snapshot(root, copy_root)
                fpath = _resolve_isolated_mutant_path(copy_root, rel_file)
                if fpath is None:
                    report["invalid_mutant"] += 1
                    report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": "path rejected outside isolated work copy"})
                    continue
                orig = fpath.read_text(encoding="utf-8")
                match_count = orig.count(target)
                if match_count != 1:
                    report["invalid_mutant"] += 1
                    report["details"].append({
                        **base_entry,
                        "status": "INVALID_MUTANT",
                        "reason": f"target snippet matched {match_count} times (must match exactly once)",
                    })
                    continue
                fpath.write_text(orig.replace(target, replacement, 1), encoding="utf-8")

                use_lib_check = (not rel_file.startswith("tests/")) and (copy_root / "src" / "lib.rs").is_file()
                check_cmd = ["cargo", "check", "--lib"] if use_lib_check else ["cargo", "check", "--tests"]
                try:
                    chk = subprocess.run(
                        check_cmd,
                        cwd=str(copy_root),
                        capture_output=True,
                        text=True,
                        env=_clean_env(shared_env),
                        timeout=timeout_sec,
                        check=False,
                    )
                except subprocess.TimeoutExpired:
                    report["unknown"] += 1
                    report["details"].append({**base_entry, "status": "UNKNOWN", "reason": "cargo check timed out"})
                    continue
                except OSError as exc:
                    report["unknown"] += 1
                    report["details"].append({**base_entry, "status": "UNKNOWN", "reason": f"cargo check error: {exc}"})
                    continue
                if chk.returncode != 0:
                    report["invalid_mutant"] += 1
                    report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": "compile failed"})
                    continue

                if engine == "verus":
                    entry = str(m.get("verus_entry") or verus_entry or "").strip() or None
                    run = (verus_runner or _run_verus_batch)(
                        copy_root,
                        tc,
                        verus_entry=entry,
                        expected_symbols=None,
                        timeout_sec=timeout_sec,
                        max_rss_mb=max_rss_mb,
                    )
                    if run.execution_status == "BUILD_ERROR":
                        report["invalid_mutant"] += 1
                        report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": "verus compile/VIR failed"})
                        continue
                    if run.execution_status == "PROVED":
                        report["survived"] += 1
                        report["details"].append({**base_entry, "status": "SURVIVED"})
                        continue
                    if run.execution_status == "COUNTEREXAMPLE":
                        observed = run.target_failures.get("__verus__", [])
                        obs_props = sorted(_extract_property_ids(observed))
                        matched = (expected_prop in obs_props) or (expected_prop in "\n".join(observed))
                        if matched:
                            report["killed"] += 1
                            report["details"].append({**base_entry, "status": "KILLED", "observed_property_ids": obs_props or [expected_prop], "observed_failures": observed[:5]})
                        else:
                            report["unattributed_failure"] += 1
                            report["details"].append({**base_entry, "status": "UNATTRIBUTED_FAILURE", "observed_property_ids": obs_props, "observed_failures": observed[:5]})
                        continue
                    report["unknown"] += 1
                    report["details"].append({**base_entry, "status": "UNKNOWN", "engine_status": run.execution_status})
                    continue

                run = (kani_runner or _run_kani_batch)(copy_root, tc, inv, harness=harness, timeout_sec=timeout_sec, harness_timeout_sec=harness_timeout_sec, max_rss_mb=max_rss_mb, env_extra=shared_env)
                if run.execution_status == "BUILD_ERROR":
                    report["invalid_mutant"] += 1
                    report["details"].append({**base_entry, "status": "INVALID_MUTANT", "reason": "kani compile failed"})
                    continue
                if run.execution_status not in ("OK", "PARTIAL_FAIL"):
                    report["unknown"] += 1
                    report["details"].append({**base_entry, "status": "UNKNOWN", "engine_status": run.execution_status})
                    continue

                resolved_key, res_err = _resolve_target_key(harness, run.targets)
                if res_err or resolved_key is None or resolved_key != base_key:
                    report["unknown"] += 1
                    report["details"].append({**base_entry, "status": "UNKNOWN", "reason": res_err or "target mismatch vs baseline"})
                    continue

                h_status = run.targets[resolved_key]
                observed = run.target_failures.get(resolved_key, [])
                observed_ids = sorted(_extract_property_ids(observed))
                if h_status == "FAILED":
                    if expected_prop in observed_ids:
                        report["killed"] += 1
                        report["details"].append({
                            **base_entry,
                            "baseline_target": base_key,
                            "status": "KILLED",
                            "observed_property_ids": observed_ids,
                            "observed_failures": observed[:5],
                        })
                    else:
                        report["unattributed_failure"] += 1
                        report["details"].append({
                            **base_entry,
                            "baseline_target": base_key,
                            "status": "UNATTRIBUTED_FAILURE",
                            "observed_property_ids": observed_ids,
                            "observed_failures": observed[:5],
                        })
                elif h_status == "SUCCESSFUL":
                    report["survived"] += 1
                    report["details"].append({**base_entry, "baseline_target": base_key, "status": "SURVIVED"})
                else:
                    report["unknown"] += 1
                    report["details"].append({**base_entry, "baseline_target": base_key, "status": "UNKNOWN"})
    return report
