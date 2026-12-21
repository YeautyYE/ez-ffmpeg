#!/usr/bin/env python3
"""Project-owned formal verification driver.

Design guarantees:
  - Strict manifest schema validation: supported non-empty engines, valid TCB refs, required_status enforcement
  - Single-read SourceInventory covering workspace Cargo.toml/Cargo.lock/toolchain/.cargo/config.toml
  - Qualified TargetId resolution (crate::mod::fn) preventing same-name harness collision or ambiguity
  - Per-obligation Verus entry & JSON func-details symbol verification
  - Isolated mutation copy with strict path-boundary & symlink enforcement + mandatory [PROP:<ID>]/symbol attribution
  - Orthogonal evidence model (evidence_scope + assumptions + conditional) & permutation-invariant aggregation
  - Honest receipt semantics: trust_level='RUN_RECORDED', generated freshness='NOT_CHECKED'
"""

from __future__ import annotations

import argparse, hashlib, importlib.util, json, os, re, subprocess, sys, tomllib
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _load_engines_mod():
    p = Path(__file__).resolve().parent / "verify_engines.py"
    spec = importlib.util.spec_from_file_location("verify_engines", p)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Failed to load verify_engines.py: {p}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["verify_engines"] = mod
    spec.loader.exec_module(mod)
    return mod


_ENG = _load_engines_mod()
SUPPORTED_ENGINES = _ENG.SUPPORTED_ENGINES
ToolchainSnapshot = _ENG.ToolchainSnapshot
EngineRun = _ENG.EngineRun
_clean_env = _ENG._clean_env
_collect_toolchain = _ENG._collect_toolchain
_run_guarded_process_group = _ENG._run_guarded_process_group
_parse_kani_sections = _ENG._parse_kani_sections
_run_kani_batch = _ENG._run_kani_batch
_classify_miri_output = _ENG._classify_miri_output
_run_miri_batch = _ENG._run_miri_batch
_run_verus_batch = _ENG._run_verus_batch

IGNORED_DIRS = frozenset({"target", ".git", "node_modules", "__pycache__"})
VALID_REQUIRED_STATUSES = frozenset({"PROVED", "PROVED_UNDER_ASSUMPTIONS", "BOUNDED_COMPLETE", "MODEL_CHECKED", "TESTED"})

RE_PROP_TAG = re.compile(r"\[PROP:([A-Za-z0-9_.-]+)\]")
RE_ADMIT = re.compile(r"\badmit\s*\(\s*\)|\bkani::assert\s*\(\s*true\s*,")
RE_VACUOUS = re.compile(r"\b(?:kani::)?assume\s*\(\s*false\s*\)|#\[\s*kani::requires\s*\(\s*false\s*\)\s*\]|\brequires\s+false\b")
RE_CFG_FORK = re.compile(r"#\[\s*cfg\s*\(\s*not\s*\(\s*(?:kani|verus_keep_ghost)\s*\)\s*\)\s*\]|\bcfg!\s*\(\s*(?:not\s*\(\s*)?(?:kani|verus_keep_ghost)\b")
RE_FN_CONTRACT = re.compile(r"#\[\s*(?:cfg_attr\s*\(\s*kani\s*,\s*)?kani::(?:proof_for_contract|requires|ensures|modifies|stub_verified)\b")
RE_LOOP_CONTRACT = re.compile(r"#\[\s*(?:cfg_attr\s*\(\s*kani\s*,\s*)?kani::(?:loop_invariant|loop_modifies|loop_decreases)\b")
RE_HARNESS_ATTR = re.compile(r"#\[\s*kani::(proof_for_contract|proof)\b")
RE_MOD_START = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{")
RE_FN_DECL = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:<|\()")
RE_TCB_EXT = re.compile(r"#\[\s*verifier::(?:external_body|assume_specification)\b|#\[\s*kani::stub\s*\(")
RE_EXTERN_C_BLOCK = re.compile(r'\bextern\s+"C(?:-unwind)?"\s*\{')


@dataclass
class SourceInventory:
    source_digest: str
    specification_digest: str
    assumptions_digest: str
    need_fn_contracts: bool
    need_loop_contracts: bool
    crate_names: tuple[str, ...]
    harness_methods: dict[str, str]
    duplicate_targets: set[str]
    short_to_qualified: dict[str, list[str]]
    static_errors: list[str]
    tcb_sites: list[dict[str, Any]]
    build_scripts: list[str]


def _load_toml(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    if not path.is_file():
        return None, None
    try:
        return tomllib.loads(path.read_text(encoding="utf-8")), None
    except Exception as exc:
        return None, f"{path}: malformed TOML ({exc})"


def _file_module_prefix(crate_name: str, rel_from_crate: str) -> list[str]:
    parts = rel_from_crate.split("/")
    if "src" in parts:
        idx = parts.index("src")
        tail = parts[idx + 1 :]
    else:
        tail = parts
    mods = [crate_name] if crate_name else []
    if not tail:
        return mods
    stem = Path(tail[-1]).stem
    mods.extend(tail[:-1])
    if stem not in {"lib", "main", "mod"}:
        mods.append(stem)
    return mods


def _scan_harness_methods(crate_name: str, rel_from_crate: str, lines: list[str]) -> tuple[dict[str, str], set[str]]:
    base_prefix = _file_module_prefix(crate_name, rel_from_crate)
    methods: dict[str, str] = {}
    dups: set[str] = set()
    mod_stack: list[tuple[str, int]] = []
    brace_depth = 0
    pending_kind: str | None = None

    for raw in lines:
        code = raw.split("//", 1)[0]
        stripped = code.strip()
        if stripped:
            m_mod = RE_MOD_START.match(code)
            if m_mod:
                mod_stack.append((m_mod.group(1), brace_depth + 1))
            m_attr = RE_HARNESS_ATTR.search(stripped)
            if m_attr:
                pending_kind = "CONTRACT_PROOF" if m_attr.group(1) == "proof_for_contract" else "BOUNDED_BMC"
            elif pending_kind is not None:
                m_fn = RE_FN_DECL.search(stripped)
                if m_fn:
                    qual = "::".join([*base_prefix, *(m for m, _ in mod_stack), m_fn.group(1)])
                    if qual in methods:
                        dups.add(qual)
                    else:
                        methods[qual] = pending_kind
                    pending_kind = None
                elif not stripped.startswith("#["):
                    pending_kind = None
        brace_depth += code.count("{") - code.count("}")
        while mod_stack and brace_depth < mod_stack[-1][1]:
            mod_stack.pop()
    return methods, dups


def _resolve_crate_for_file(file_path: Path, crate_roots: list[tuple[Path, str]]) -> tuple[str, str]:
    for c_dir, c_name in crate_roots:
        try:
            rel = file_path.relative_to(c_dir).as_posix()
            return c_name, rel
        except ValueError:
            continue
    return "", file_path.name


def _is_build_input(rel_posix: str) -> bool:
    name = Path(rel_posix).name
    if name in {"Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml"}:
        return True
    if rel_posix.endswith(".cargo/config.toml") or rel_posix.endswith(".cargo/config"):
        return True
    return False


def _build_inventory(root: Path) -> SourceInventory:
    src_hasher = hashlib.sha256()
    spec_hasher = hashlib.sha256()
    tcb_hasher = hashlib.sha256()

    build_scripts: list[str] = []
    static_errors: list[str] = []
    tcb_sites: list[dict[str, Any]] = []
    harness_methods: dict[str, str] = {}
    need_fn = False
    need_loop = False

    def _feed(h: Any, rel: str, raw: bytes) -> None:
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update(raw)
        h.update(b"\0")

    all_files: list[Path] = []
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        rel_parts = p.relative_to(root).parts
        if any(part in IGNORED_DIRS for part in rel_parts):
            continue
        all_files.append(p)
    all_files.sort()

    crate_roots: list[tuple[Path, str]] = []
    root_manifest = root / "Cargo.toml"
    if root_manifest.is_file():
        meta_proc = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps", "--manifest-path", str(root_manifest)],
            cwd=str(root),
            capture_output=True,
            text=True,
            env=_clean_env(),
            check=False,
        )
        if meta_proc.returncode != 0:
            static_errors.append(f"[FV012] cargo metadata failed for root Cargo.toml: {meta_proc.stderr.strip()[:200]}")
        else:
            try:
                meta = json.loads(meta_proc.stdout)
                for pkg in meta.get("packages") or []:
                    mp = pkg.get("manifest_path")
                    pname = pkg.get("name")
                    if isinstance(mp, str) and isinstance(pname, str) and pname.strip():
                        crate_roots.append((Path(mp).resolve().parent, pname.strip().replace("-", "_")))
            except json.JSONDecodeError as exc:
                static_errors.append(f"[FV012] malformed cargo metadata JSON: {exc}")
    if not crate_roots:
        for p in all_files:
            rel = p.relative_to(root).as_posix()
            if rel.startswith("verification/") or p.name != "Cargo.toml":
                continue
            if rel.startswith("examples/") and Path(rel).parent != Path("examples"):
                continue
            cdata, _ = _load_toml(p)
            pkg = (cdata or {}).get("package")
            if isinstance(pkg, dict) and isinstance(pkg.get("name"), str) and pkg["name"].strip():
                crate_roots.append((p.parent, pkg["name"].strip().replace("-", "_")))
    crate_roots.sort(key=lambda item: len(item[0].parts), reverse=True)

    standalone_example_dirs = {
        p.parent
        for p in all_files
        if p.name == "Cargo.toml"
        and p.relative_to(root).as_posix().startswith("examples/")
        and p.parent != root / "examples"
    }

    duplicate_targets: set[str] = set()
    for p in all_files:
        rel = p.relative_to(root).as_posix()
        if any(ex_dir == p.parent or ex_dir in p.parents for ex_dir in standalone_example_dirs):
            continue
        if rel.startswith("verification/"):
            if p.name != "receipt.json" and not p.name.endswith(".tmp"):
                raw_spec = p.read_bytes()
                _feed(spec_hasher, rel, raw_spec)
                if rel in {"verification/tcb.toml", "verification/ffi-contracts.toml"}:
                    _feed(tcb_hasher, rel, raw_spec)
            continue

        if _is_build_input(rel):
            _feed(src_hasher, rel, p.read_bytes())
            continue

        if p.suffix.lower() != ".rs":
            continue

        raw_bytes = p.read_bytes()
        _feed(src_hasher, rel, raw_bytes)
        if p.name == "build.rs":
            build_scripts.append(rel)
            continue

        txt = raw_bytes.decode("utf-8", errors="replace")
        if RE_FN_CONTRACT.search(txt):
            need_fn = True
        if RE_LOOP_CONTRACT.search(txt):
            need_loop = True
        lines = txt.splitlines()
        c_name, rel_from_crate = _resolve_crate_for_file(p, crate_roots)
        file_methods, file_dups = _scan_harness_methods(c_name, rel_from_crate, lines)
        duplicate_targets.update(file_dups)
        for qual, kind in file_methods.items():
            if qual in harness_methods:
                duplicate_targets.add(qual)
            else:
                harness_methods[qual] = kind
        for lineno, line in enumerate(lines, 1):
            if line.strip().startswith("//"):
                continue
            code = line.split("//", 1)[0]
            if RE_ADMIT.search(code):
                static_errors.append(f"[FV001] {rel}:{lineno} unconditional proof bypass")
            if RE_VACUOUS.search(code):
                static_errors.append(f"[FV007] {rel}:{lineno} vacuous precondition (false)")
            if RE_CFG_FORK.search(code):
                static_errors.append(f"[SRC002] {rel}:{lineno} verification cfg forks production code")
            if RE_TCB_EXT.search(code):
                tcb_sites.append({"file": rel, "line": lineno, "kind": "verifier_assumption"})
            elif RE_EXTERN_C_BLOCK.search(code):
                tcb_sites.append({"file": rel, "line": lineno, "kind": "extern_c_ffi"})

    short_map: dict[str, list[str]] = {}
    for qual in sorted(harness_methods):
        short = qual.split("::")[-1]
        short_map.setdefault(short, []).append(qual)

    return SourceInventory(
        source_digest=src_hasher.hexdigest(),
        specification_digest=spec_hasher.hexdigest(),
        assumptions_digest=tcb_hasher.hexdigest(),
        need_fn_contracts=need_fn,
        need_loop_contracts=need_loop,
        crate_names=tuple(sorted({c for _, c in crate_roots})),
        harness_methods=harness_methods,
        duplicate_targets=duplicate_targets,
        short_to_qualified=short_map,
        static_errors=static_errors,
        tcb_sites=tcb_sites,
        build_scripts=build_scripts,
    )


def _audit_manifests_and_tcb(
    root: Path, inv: SourceInventory, base_tcb_path: Path | None = None, *,
    fail_on_tcb_delta: bool = False, allow_tcb_delta: bool = False,
) -> tuple[list[str], dict[str, Any], dict[str, Any] | None]:
    errors = list(inv.static_errors)
    if fail_on_tcb_delta and allow_tcb_delta:
        errors.append("[FV012] --fail-on-tcb-delta and --allow-tcb-delta are mutually exclusive")
    ver_dir = root / "verification"
    loaded: dict[str, dict[str, Any]] = {}
    for name in ("policy.toml", "obligations.toml", "tcb.toml", "ffi-contracts.toml"):
        data, err = _load_toml(ver_dir / name)
        if err:
            errors.append(f"[FV012] {err}")
            continue
        if data is None:
            errors.append(f"[FV012] missing required manifest: verification/{name}")
            continue
        loaded[name] = data
        if name == "policy.toml":
            for k in ("disable_unwinding_assertions", "disable_memory_safety_checks", "disable_overflow_checks", "allow_admit"):
                if data.get(k) is True:
                    errors.append(f"[FV008] {name}: {k}=true is forbidden")
        for key in ("obligation", "assumption", "contract"):
            items = data.get(key)
            if not isinstance(items, list):
                continue
            seen: set[str] = set()
            for item in items:
                if not isinstance(item, dict):
                    errors.append(f"[FV012] {name}: non-table entry in [[{key}]]")
                    continue
                ident = str(item.get("id") or item.get("symbol") or "").strip()
                if not ident:
                    errors.append(f"[FV012] {name}: missing id/symbol in [[{key}]]")
                elif ident in seen:
                    errors.append(f"[FV012] {name}: duplicate id '{ident}' in [[{key}]]")
                seen.add(ident)

    reg_assumptions: dict[str, dict[str, Any]] = {}
    reg_build_scripts: set[str] = set()
    for a in (loaded.get("tcb.toml") or {}).get("assumption") or []:
        if not isinstance(a, dict):
            continue
        aid = str(a.get("id") or "").strip()
        sym = str(a.get("symbol") or "").strip()
        if aid:
            reg_assumptions[aid] = a
        if a.get("kind") == "build_script" and sym:
            reg_build_scripts.add(sym)

    ob_doc = loaded.get("obligations.toml")
    if ob_doc is not None:
        raw_obs = ob_doc.get("obligation")
        if not isinstance(raw_obs, list) or not raw_obs:
            errors.append("[FV012] obligations.toml: must declare at least one [[obligation]]")
        else:
            for ob in raw_obs:
                if not isinstance(ob, dict):
                    continue
                oid = str(ob.get("id") or "<unnamed>")
                engs = ob.get("engines")
                if not isinstance(engs, list) or not engs:
                    errors.append(f"[FV012] obligation '{oid}': 'engines' must be a non-empty list")
                else:
                    seen_e: set[str] = set()
                    for e in engs:
                        if not isinstance(e, str) or e.lower() not in SUPPORTED_ENGINES:
                            errors.append(f"[FV012] obligation '{oid}': unsupported engine {e!r}")
                        elif e.lower() in seen_e:
                            errors.append(f"[FV012] obligation '{oid}': duplicate engine {e!r}")
                        else:
                            seen_e.add(e.lower())
                    if "verus" in seen_e:
                        ve = str(ob.get("verus_entry") or "").strip()
                        if not ve or _ENG._resolve_isolated_mutant_path(root, ve) is None:
                            errors.append(f"[FV012] obligation '{oid}': missing or unsafe verus_entry {ve!r}")
                req_st = ob.get("required_status")
                if req_st is not None and str(req_st) not in VALID_REQUIRED_STATUSES:
                    errors.append(f"[FV012] obligation '{oid}': invalid required_status {req_st!r}")
                assumps = ob.get("assumptions")
                if assumps is not None:
                    if not isinstance(assumps, list) or not all(isinstance(x, str) and x.strip() for x in assumps):
                        errors.append(f"[FV012] obligation '{oid}': 'assumptions' must be a list of non-empty TCB IDs")
                    else:
                        for aid in assumps:
                            if aid not in reg_assumptions:
                                errors.append(f"[FV011] obligation '{oid}': references unregistered TCB assumption '{aid}'")

    for bs in inv.build_scripts:
        if bs not in reg_build_scripts and "build.rs" not in reg_build_scripts:
            errors.append(f"[SRC005] Unregistered build script '{bs}' must be audited in verification/tcb.toml (kind='build_script').")

    delta = None
    if base_tcb_path is not None:
        if not base_tcb_path.is_file():
            errors.append(f"[FV012] base_tcb not found: {base_tcb_path}")
        else:
            base_data, base_err = _load_toml(base_tcb_path)
            if base_err:
                errors.append(f"[FV012] base_tcb: {base_err}")
            else:
                base_map = {str(a.get("id")): a for a in ((base_data or {}).get("assumption") or []) if isinstance(a, dict) and a.get("id")}
                delta = {"added": sorted(set(reg_assumptions) - set(base_map)), "removed": sorted(set(base_map) - set(reg_assumptions)), "modified": sorted(k for k in (set(reg_assumptions) & set(base_map)) if reg_assumptions[k] != base_map[k])}
                forbid_new = any(isinstance(o, dict) and o.get("allow_new_tcb") is False for o in ((ob_doc or {}).get("obligation") or []))
                if not allow_tcb_delta and (fail_on_tcb_delta or forbid_new) and (delta["added"] or delta["modified"]):
                    errors.append(f"[FV011] unapproved TCB delta: {delta}")

    tcb_report = {"ok": len(errors) == 0, "errors": errors, "registered_ids": sorted(reg_assumptions), "discovered_sites": inv.tcb_sites, "unregistered_build_scripts": [bs for bs in inv.build_scripts if bs not in reg_build_scripts and "build.rs" not in reg_build_scripts], "delta": delta}
    return errors, tcb_report, ob_doc


def _check_strict_toolchain(policy_doc: dict[str, Any], tc: ToolchainSnapshot, requested: set[str]) -> list[str]:
    pins = policy_doc.get("toolchains") if isinstance(policy_doc.get("toolchains"), dict) else {}
    errs: list[str] = []
    if "kani" in requested and pins.get("kani") and str(pins["kani"]) not in tc.kani:
        errs.append(f"[FV012] kani version mismatch: need {pins['kani']}, got {tc.kani!r}")
    if "verus" in requested and pins.get("verus") and str(pins["verus"]) not in tc.verus:
        errs.append(f"[FV012] verus version mismatch: need {pins['verus']}, got {tc.verus!r}")
    if "miri" in requested and not tc.miri:
        errs.append("[FV012] miri toolchain unavailable")
    ff_line = str(pins.get("ffmpeg_ci_line") or "").strip()
    major_map = {"9.0": "63.", "8.1": "62.", "7.1": "61."}
    if ff_line in major_map:
        avc = tc.native_lib_versions.get("libavcodec", "")
        if not avc.startswith(major_map[ff_line]):
            errs.append(f"[FV012] libavcodec version mismatch for line {ff_line}: got {avc!r}")
    return errs


def _status_satisfies(actual: str, required: str) -> bool:
    if actual == required:
        return True
    if actual == "PROVED":
        return required in {"PROVED_UNDER_ASSUMPTIONS", "BOUNDED_COMPLETE", "MODEL_CHECKED", "TESTED"}
    if actual in {"PROVED_UNDER_ASSUMPTIONS", "BOUNDED_COMPLETE"}:
        return required in {"MODEL_CHECKED", "TESTED"}
    if actual == "MODEL_CHECKED":
        return required == "TESTED"
    return False


_resolve_target_key = _ENG._resolve_target_key
_resolve_isolated_mutant_path = _ENG._resolve_isolated_mutant_path
_extract_property_ids = _ENG._extract_property_ids


def _run_mutations(*args: Any, **kwargs: Any) -> dict[str, Any]:
    kwargs.setdefault("kani_runner", _run_kani_batch)
    kwargs.setdefault("verus_runner", _run_verus_batch)
    return _ENG._run_mutations(*args, **kwargs)


def _evaluate_kani_obligation(ob: dict[str, Any], run: EngineRun, inv: SourceInventory) -> tuple[bool, str, str | None, list[str], set[str]]:
    expected = [str(h) for h in (ob.get("expected_harnesses") or [])]
    if not expected:
        return False, "MISSING_OBLIGATION", None, [], set()
    if run.execution_status in ("TOOL_ERROR", "UNSUPPORTED", "UNKNOWN", "NOT_RUN", "AMBIGUOUS_TARGET"):
        return False, run.execution_status, None, expected, set()

    assigned: set[str] = set()
    missing: list[str] = []
    ambiguous: list[str] = []
    failed_targets: list[str] = []
    unknown_methods: list[str] = []
    methods: set[str] = set()

    for h in expected:
        t_key, t_err = _resolve_target_key(h, run.targets)
        if t_err == "AMBIGUOUS_TARGET":
            ambiguous.append(h)
            continue
        if t_key is None:
            missing.append(h)
            continue
        assigned.add(t_key)
        if run.targets[t_key] == "FAILED":
            failed_targets.append(t_key)
            continue
        if t_key in run.duplicate_targets or t_key in inv.duplicate_targets:
            ambiguous.append(t_key)
            continue
        if t_key in inv.harness_methods:
            methods.add(inv.harness_methods[t_key])
        else:
            unknown_methods.append(t_key)

    if ambiguous:
        return False, "AMBIGUOUS_TARGET", None, sorted(ambiguous), assigned
    if failed_targets:
        return False, "COUNTEREXAMPLE", None, sorted(missing), assigned
    if missing:
        return False, "MISSING_OBLIGATION", None, sorted(missing), assigned
    if unknown_methods:
        return False, "UNKNOWN", None, sorted(unknown_methods), assigned
    scope = "CONTRACT_PROOF" if methods == {"CONTRACT_PROOF"} else "BOUNDED_COMPLETE"
    return True, scope, scope, [], assigned


def aggregate_obligations(
    obligations: list[dict[str, Any]],
    unassigned_failures: list[str] | None = None,
) -> dict[str, Any]:
    unassigned = sorted(set(unassigned_failures or []))
    counts = Counter(str(ob.get("status") or "UNKNOWN") for ob in obligations)
    failed = sorted(
        str(ob.get("id") or "")
        for ob in obligations
        if not ob.get("ok") and str(ob.get("status")) != "UNKNOWN"
    )
    unknown = sorted(
        str(ob.get("id") or "")
        for ob in obligations
        if str(ob.get("status")) == "UNKNOWN"
    )
    all_ok = bool(obligations) and not failed and not unknown and not unassigned
    return {
        "verdict": "SATISFIED" if all_ok else "UNSATISFIED",
        "ok": all_ok,
        "evidence_summary": dict(sorted(counts.items())),
        "failed_obligations": failed,
        "unknown_obligations": unknown,
        "unassigned_failures": unassigned,
    }


def verify_receipt_freshness(root: Path, receipt_path: Path, *, strict_toolchain: bool = False, miri_toolchain: str = "nightly") -> dict[str, Any]:
    root = root.resolve()
    if not receipt_path.is_file():
        return {"ok": False, "freshness": "TOOL_ERROR", "error": f"Receipt not found: {receipt_path}"}
    try:
        rec = json.loads(receipt_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {"ok": False, "freshness": "TOOL_ERROR", "error": f"Malformed receipt JSON: {exc}"}
    if not isinstance(rec, dict):
        return {"ok": False, "freshness": "INVALID_RECEIPT", "errors": ["receipt root must be an object"]}
    inv = _build_inventory(root)
    audit_errs, _, ob_data = _audit_manifests_and_tcb(root, inv)
    policy_doc, _ = _load_toml(root / "verification" / "policy.toml")
    policy_doc = policy_doc or {}
    req_engines = set(rec.get("requested_engines") or SUPPORTED_ENGINES)
    tc = _collect_toolchain(root, req_engines, miri_toolchain=miri_toolchain)
    if strict_toolchain:
        audit_errs.extend(_check_strict_toolchain(policy_doc, tc, req_engines))
    if audit_errs:
        return {"ok": False, "freshness": "INVALID_RECEIPT", "errors": audit_errs, "drifted_fields": []}
    current = {"source_digest": inv.source_digest, "specification_digest": inv.specification_digest, "assumptions_digest": inv.assumptions_digest, "toolchain_digest": tc.digest}
    drifts = [k for k, v in current.items() if rec.get(k) != v]
    if drifts:
        return {"ok": False, "freshness": "STALE_RECEIPT", "drifted_fields": drifts}
    bad: list[str] = []
    if rec.get("ok") is not True or rec.get("verdict") != "SATISFIED" or rec.get("status") != "SATISFIED":
        bad.append("receipt ok/verdict/status inconsistent or not SATISFIED")
    if rec.get("trust_level") not in {"RUN_RECORDED", "RUN_ATTESTED", "REPRODUCED", "KERNEL_CHECKED"}:
        bad.append(f"invalid trust_level: {rec.get('trust_level')!r}")
    for key in ("failed_obligations", "unknown_obligations", "unassigned_failures"):
        if rec.get(key):
            bad.append(f"non-empty {key}: {rec.get(key)}")
    ob_cfg_map = {str(o.get("id")): o for o in ((ob_data or {}).get("obligation") or []) if isinstance(o, dict) and o.get("id")}
    rec_obs = rec.get("obligations")
    if not isinstance(rec_obs, list) or not rec_obs:
        bad.append("missing or empty obligations list")
    else:
        rec_map = {str(o.get("id")): o for o in rec_obs if isinstance(o, dict) and o.get("id")}
        if set(rec_map) != set(ob_cfg_map):
            bad.append(f"obligations mismatch: {sorted(rec_map)} vs {sorted(ob_cfg_map)}")
        req_mut = bool(policy_doc.get("require_mutation_proof"))
        for oid, ocfg in ob_cfg_map.items():
            ro = rec_map.get(oid) or {}
            req_st = str(ocfg.get("required_status") or "").strip()
            if ro.get("ok") is not True or (req_st and not _status_satisfies(str(ro.get("status") or ""), req_st)):
                bad.append(f"obligation {oid} not satisfied: ok={ro.get('ok')} status={ro.get('status')}")
            engs = {str(e).lower() for e in (ocfg.get("engines") or [])}
            if req_mut and (engs & {"kani", "verus"}):
                m = ro.get("mutation")
                if not isinstance(m, dict) or int(m.get("required") or 0) < 1 or m.get("killed") != m.get("required") or any(int(m.get(k) or 0) != 0 for k in ("survived", "invalid_mutant", "unattributed_failure", "unknown")):
                    bad.append(f"obligation {oid} missing complete mutation proof")
    if bad:
        return {"ok": False, "freshness": "INVALID_RECEIPT", "errors": bad, "verdict": rec.get("verdict", "UNSATISFIED"), "drifted_fields": []}
    return {"ok": True, "freshness": "INPUTS_MATCHED", "trust_level": rec["trust_level"], "verdict": "SATISFIED", "drifted_fields": []}


def run_verification(
    root: Path, *, run_mutation: bool = False, receipt_path: Path | None = None,
    base_tcb_path: Path | None = None, fail_on_tcb_delta: bool = False,
    allow_tcb_delta: bool = False, strict_toolchain: bool = False,
    miri_toolchain: str = "nightly", timeout_sec: int = 180,
    harness_timeout_sec: int = 60, max_rss_mb: int = 4096,
) -> dict[str, Any]:
    root = root.resolve()
    inv = _build_inventory(root)
    errors, tcb_report, ob_data = _audit_manifests_and_tcb(root, inv, base_tcb_path=base_tcb_path, fail_on_tcb_delta=fail_on_tcb_delta, allow_tcb_delta=allow_tcb_delta)
    if errors:
        return {"verdict": "BLOCKED", "status": "BLOCKED", "ok": False, "errors": errors, "obligations": []}
    if not ob_data:
        return {"verdict": "TOOL_ERROR", "status": "TOOL_ERROR", "ok": False, "errors": ["obligations.toml missing"], "obligations": []}
    policy_doc, _ = _load_toml(root / "verification" / "policy.toml")
    policy_doc = policy_doc or {}
    require_mut = bool(policy_doc.get("require_mutation_proof"))
    obligations_cfg = [o for o in (ob_data.get("obligation") or []) if isinstance(o, dict)]
    requested = {str(e).lower() for ob in obligations_cfg for e in ob["engines"]}
    tc = _collect_toolchain(root, requested, miri_toolchain=miri_toolchain)
    if strict_toolchain:
        tc_errs = _check_strict_toolchain(policy_doc, tc, requested)
        if tc_errs:
            return {"verdict": "BLOCKED", "status": "BLOCKED", "ok": False, "errors": tc_errs, "obligations": []}

    kani_run = (
        _run_kani_batch(root, tc, inv, timeout_sec=timeout_sec, harness_timeout_sec=harness_timeout_sec, max_rss_mb=max_rss_mb)
        if "kani" in requested
        else EngineRun("kani", "NOT_RUN")
    )
    miri_cache: dict[tuple[str | None, tuple[str, ...]], EngineRun] = {}
    miri_tails: list[str] = []
    verus_cache: dict[tuple[str | None, tuple[str, ...]], EngineRun] = {}
    verus_tails: list[str] = []

    all_assigned_kani: set[str] = set()
    obligations_out: list[dict[str, Any]] = []
    for ob in obligations_cfg:
        ob_id = str(ob.get("id") or "")
        engines = [str(e).lower() for e in ob["engines"]]
        assumptions = [str(a) for a in (ob.get("assumptions") or [])]
        required_status = str(ob.get("required_status") or "").strip() or None
        verus_entry = str(ob.get("verus_entry") or "").strip() or None
        verus_expected = [str(x) for x in (ob.get("expected_verus_symbols") or [])]
        eng_statuses: dict[str, str] = {}
        eng_scopes: dict[str, str] = {}
        completed_engines: set[str] = set()
        missing: list[str] = []
        ob_status = "NOT_RUN"

        assigned_for_ob: set[str] = set()
        if "kani" in engines:
            k_ok, k_st, k_scope, missing, assigned_for_ob = _evaluate_kani_obligation(ob, kani_run, inv)
            all_assigned_kani.update(assigned_for_ob)
            eng_statuses["kani"] = k_st
            if k_ok and k_scope:
                completed_engines.add("kani")
                eng_scopes["kani"] = k_scope
            else:
                ob_status = k_st

        if "miri" in engines:
            m_filter = str(ob.get("miri_filter")).strip() if ob.get("miri_filter") else None
            m_expected = [str(x) for x in (ob.get("expected_miri_tests") or [])]
            cache_key = (m_filter, tuple(m_expected))
            if cache_key not in miri_cache:
                m_run = _run_miri_batch(root, tc, miri_filter=m_filter, expected_tests=m_expected or None, timeout_sec=timeout_sec, max_rss_mb=max_rss_mb, miri_toolchain=miri_toolchain)
                miri_cache[cache_key] = m_run
                if m_run.tail:
                    miri_tails.append(m_run.tail)
            m_run = miri_cache[cache_key]
            eng_statuses["miri"] = m_run.execution_status
            if m_run.execution_status == "TESTED":
                completed_engines.add("miri")
                eng_scopes["miri"] = "TESTED"
            elif ob_status == "NOT_RUN":
                ob_status = m_run.execution_status

        if "verus" in engines:
            v_key = (verus_entry, tuple(verus_expected))
            if v_key not in verus_cache:
                v_run = _run_verus_batch(root, tc, verus_entry=verus_entry, expected_symbols=verus_expected or None, timeout_sec=timeout_sec, max_rss_mb=max_rss_mb)
                verus_cache[v_key] = v_run
                if v_run.tail:
                    verus_tails.append(v_run.tail)
            v_run = verus_cache[v_key]
            eng_statuses["verus"] = v_run.execution_status
            if v_run.execution_status == "PROVED":
                completed_engines.add("verus")
                eng_scopes["verus"] = "VERUS_PROVED"
            elif ob_status == "NOT_RUN":
                ob_status = v_run.execution_status

        ob_ok = bool(engines) and completed_engines == set(engines)
        evidence_scope = eng_scopes.get("verus") or eng_scopes.get("kani") or eng_scopes.get("miri") or "NONE"
        if ob_ok:
            ob_status = "PROVED_UNDER_ASSUMPTIONS" if assumptions else ("PROVED" if evidence_scope == "VERUS_PROVED" else evidence_scope)
            if required_status and not _status_satisfies(ob_status, required_status):
                ob_ok, ob_status = False, "INSUFFICIENT_EVIDENCE"

        mut_report = None
        mut_spec_rel = ob.get("mutation_spec")
        needs_mut = bool({"kani", "verus"} & set(engines))
        if ob_ok and needs_mut and require_mut and (not run_mutation or not mut_spec_rel):
            ob_ok, ob_status = False, "MISSING_MUTATION_PROOF"
        elif run_mutation and ob_ok and needs_mut and mut_spec_rel:
            mut_path = root / str(mut_spec_rel)
            if not mut_path.is_file():
                ob_ok, ob_status = False, "TOOL_ERROR"
            else:
                mut_report = _run_mutations(root, ob_id, str(ob.get("symbol") or ""), mut_path, tc, inv, assigned_for_ob, verus_entry=verus_entry, timeout_sec=timeout_sec, harness_timeout_sec=harness_timeout_sec, max_rss_mb=max_rss_mb)
                if mut_report["survived"] > 0:
                    ob_ok, ob_status = False, "SURVIVED_MUTATION"
                elif mut_report["unattributed_failure"] > 0:
                    ob_ok, ob_status = False, "UNATTRIBUTED_FAILURE"
                elif mut_report["invalid_mutant"] > 0:
                    ob_ok, ob_status = False, "INVALID_MUTANT"
                elif mut_report["unknown"] > 0:
                    ob_ok, ob_status = False, "UNKNOWN"
                elif mut_report["required"] < 1 or mut_report["killed"] != mut_report["required"]:
                    ob_ok, ob_status = False, "MISSING_MUTATION_PROOF"

        obligations_out.append({"id": ob_id, "symbol": ob.get("symbol", ""), "ok": ob_ok, "status": ob_status, "required_status": required_status, "evidence_scope": evidence_scope, "assumptions": assumptions, "conditional": bool(assumptions), "engine_statuses": eng_statuses, "expected_harnesses": [str(h) for h in (ob.get("expected_harnesses") or [])], "missing_harnesses": missing, "mutation": mut_report})

    unassigned_failures = sorted(
        t for t, st in kani_run.targets.items() if st == "FAILED" and t not in all_assigned_kani
    )
    agg = aggregate_obligations(obligations_out, unassigned_failures=unassigned_failures)
    receipt = {
        "schema_version": 4,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "trust_level": "RUN_RECORDED",
        "freshness": "NOT_CHECKED",
        "requested_engines": sorted(requested),
        **agg,
        "status": agg["verdict"],
        "source_digest": inv.source_digest,
        "specification_digest": inv.specification_digest,
        "assumptions_digest": inv.assumptions_digest,
        "toolchain": {"rustc": tc.rustc, "kani": tc.kani, "miri": tc.miri, "verus": tc.verus},
        **({"native_lib_versions": tc.native_lib_versions} if tc.native_lib_versions else {}),
        "toolchain_digest": tc.digest,
        "registered_tcb_ids": tcb_report["registered_ids"],
        "tcb_delta": tcb_report["delta"],
        "obligations": obligations_out,
        "tail": "\n".join(x for x in (kani_run.tail, "\n".join(miri_tails), "\n".join(verus_tails)) if x)[-2000:],
    }
    if receipt_path is not None:
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = receipt_path.with_suffix(receipt_path.suffix + ".tmp")
        tmp_path.write_text(json.dumps(receipt, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp_path, receipt_path)
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Project formal verification runner")
    parser.add_argument("--root", default=".", help="Project root")
    parser.add_argument("--mutation", action="store_true", help="Run isolated domain mutation proofs")
    parser.add_argument("--audit-tcb", action="store_true", help="Run TCB ledger & delta audit only")
    parser.add_argument("--base-tcb", help="Optional baseline tcb.toml for PR delta calculation")
    parser.add_argument("--fail-on-tcb-delta", action="store_true", help="Fail closed on any TCB addition or modification vs --base-tcb")
    parser.add_argument("--allow-tcb-delta", action="store_true", help="Allow approved TCB additions/modifications vs --base-tcb while recording delta")
    parser.add_argument("--strict-toolchain", action="store_true", help="Enforce [toolchains] pins from verification/policy.toml")
    parser.add_argument("--miri-toolchain", default="nightly", help="Rustup toolchain name used for Miri")
    parser.add_argument("--receipt", help="Write VerificationReceipt JSON to path")
    parser.add_argument("--verify-receipt", help="Check input-digest freshness and internal consistency of an existing receipt JSON")
    parser.add_argument("--timeout", type=int, default=180, help="Wall-clock timeout in seconds")
    parser.add_argument("--harness-timeout", type=int, default=60, help="Per-harness Kani timeout in seconds")
    parser.add_argument("--max-rss-mb", type=int, default=4096, help="Process-group RSS ceiling in MB (auto killpg)")
    parser.add_argument("--json", action="store_true", help="Emit JSON report")
    args = parser.parse_args(argv)
    if args.fail_on_tcb_delta and args.allow_tcb_delta:
        parser.error("--fail-on-tcb-delta and --allow-tcb-delta are mutually exclusive")

    root = Path(args.root).resolve()
    if args.verify_receipt:
        rep = verify_receipt_freshness(root, Path(args.verify_receipt), strict_toolchain=args.strict_toolchain, miri_toolchain=args.miri_toolchain)
        print(json.dumps(rep, indent=2, ensure_ascii=False) if args.json else f"receipt-check: freshness={rep['freshness']} ok={rep['ok']}")
        return 0 if rep.get("ok") else 1

    if args.audit_tcb:
        inv = _build_inventory(root)
        _, rep, _ = _audit_manifests_and_tcb(root, inv, base_tcb_path=Path(args.base_tcb) if args.base_tcb else None, fail_on_tcb_delta=args.fail_on_tcb_delta, allow_tcb_delta=args.allow_tcb_delta)
        print(json.dumps(rep, indent=2, ensure_ascii=False) if args.json else f"tcb-audit: ok={rep['ok']} ids={len(rep['registered_ids'])}")
        return 0 if rep.get("ok") else 1

    rep = run_verification(root, run_mutation=args.mutation, receipt_path=Path(args.receipt) if args.receipt else None, base_tcb_path=Path(args.base_tcb) if args.base_tcb else None, fail_on_tcb_delta=args.fail_on_tcb_delta, allow_tcb_delta=args.allow_tcb_delta, strict_toolchain=args.strict_toolchain, miri_toolchain=args.miri_toolchain, timeout_sec=args.timeout, harness_timeout_sec=args.harness_timeout, max_rss_mb=args.max_rss_mb)
    if args.json:
        print(json.dumps(rep, indent=2, ensure_ascii=False))
    else:
        print(f"verify: verdict={rep['verdict']} ok={rep['ok']} trust={rep.get('trust_level', 'NONE')}")
        for ob in rep.get("obligations") or []:
            print(f"  [{ob['id']}] status={ob['status']} scope={ob.get('evidence_scope')} conditional={ob.get('conditional')}")
        for err in rep.get("errors") or []:
            print(f"  ERROR: {err}", file=sys.stderr)
    return 0 if rep.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
