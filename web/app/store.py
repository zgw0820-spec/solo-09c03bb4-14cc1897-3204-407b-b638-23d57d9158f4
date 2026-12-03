"""
store.py — 试跑平台的内存状态与编排逻辑（线程安全）。

核心不变量（对应需求“旧轮结果不能给新轮放行”）:
  * 每次“开始试跑”都创建一个全新的 Round（含唯一 round_id）；
  * 每个 (round, candidate, profile) 对应一个 Job，任务载荷在创建时
    固化候选源码内容与 sha256；
  * 双端兼容性结论与下载放行只依据“该 round 内”的两个 Job 结果计算；
  * 下载接口以 URL 中的 round_id 为准，绝不参考其它轮次的通过记录。

领活队列（与历史轮次数量无关）:
  * self._queues[profile] 是按“最初入队序号”排序的就绪任务列表，空轮询
    与领取下一项只碰这个队列头部，不扫描历史轮次；
  * 每个轮次建 Job 时把 job 的入队序号记为全局递增计数器 enqueue_seq；
    租约到期重派时沿用原序号，因此“按最初的排队位置再次参与认领”；
  * 认领在 Store 锁内完成状态迁移 + attempts 自增，一笔任务同一时刻只会
    由一台工作器领到（并发认领也只会有一个赢家）；
  * 每次认领发出不可猜测的 claim_token，只有“当前租约”的 start/result
    （job_id + token + worker_id 全匹配）才被接受；租约过期后旧 token 失效，
    迟到开工与迟到结果不改变任务进度、判定或下载资格。
"""
from __future__ import annotations

import hashlib
import heapq
import hmac
import json
import os
import secrets
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

PROFILES: Dict[str, Dict[str, str]] = {
    "debian11": {
        "id": "debian11",
        "label": "Debian 11",
        "codename": "bullseye",
        "gcc_hint": "GCC 10.2",
        "glibc_hint": "glibc 2.31",
        "docker_image": "debian:11",
    },
    "debian12": {
        "id": "debian12",
        "label": "Debian 12",
        "codename": "bookworm",
        "gcc_hint": "GCC 12.2",
        "glibc_hint": "glibc 2.36",
        "docker_image": "debian:12",
    },
}
PROFILE_ORDER = ["debian11", "debian12"]

JOB_STATUSES = {"queued", "claimed", "running", "succeeded", "failed"}
TERMINAL_STATUSES = ("succeeded", "failed")
# 工作器认领后超过该秒数没有终态，视为租约过期（可重新排队）
LEASE_TIMEOUT_SECONDS = 240
# 单笔任务最多被认领几次；用完即记为失败（不再参与认领）
MAX_CLAIM_ATTEMPTS = 3
WORKER_ONLINE_SECONDS = 45
MAX_DELAY_SECONDS = 120


def _env_float(name: str, default: float) -> float:
    """读取数值型环境变量（部署/自测可调；非法值回退默认）。"""
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default

_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CANDIDATES_DIR = _REPO_ROOT / "candidates"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def short_id(prefix: str, n: int = 4) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:n]}"


def round_id_now() -> str:
    return "R-" + datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:4]


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def load_catalog(candidates_dir: Path) -> List[Dict[str, Any]]:
    """扫描 candidates/<id>/candidate.json，装载源码与共享样例。"""
    catalog: List[Dict[str, Any]] = []
    if not candidates_dir.exists():
        return catalog
    for manifest_path in sorted(candidates_dir.glob("*/candidate.json")):
        cdir = manifest_path.parent
        with open(manifest_path, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)
        source_file = manifest["source_file"]
        source_path = cdir / source_file
        source_code = source_path.read_text(encoding="utf-8")
        samples_rel = manifest.get("samples_file", "../samples.json")
        samples_path = (cdir / samples_rel).resolve()
        with open(samples_path, "r", encoding="utf-8") as fh:
            samples_doc = json.load(fh)
        compile_cfg = manifest.get("compile", {})
        catalog.append({
            "id": manifest["id"],
            "name": manifest.get("name", manifest["id"]),
            "version": manifest.get("version", ""),
            "kind": manifest.get("kind", ""),
            "summary": manifest.get("summary", ""),
            "description": manifest.get("description", ""),
            "notes": manifest.get("notes", ""),
            "expectation": manifest.get("expectation", ""),
            "source_file": source_file,
            "source_code": source_code,
            "source_sha256": sha256_text(source_code),
            "source_bytes": len(source_code.encode("utf-8")),
            "compile": {
                "cc": compile_cfg.get("cc", "gcc"),
                "cflags": compile_cfg.get("cflags", ["-std=c11", "-Wall", "-Wextra", "-O2"]),
                "ldflags": compile_cfg.get("ldflags", []),
            },
            "samples": samples_doc.get("cases", []),
            "samples_schema": samples_doc.get("schema", ""),
            "sample_count": len(samples_doc.get("cases", [])),
            "candidate_dir": str(cdir),
        })
    return catalog


class Store:
    def __init__(self, candidates_dir: Optional[str] = None) -> None:
        self.candidates_dir = Path(candidates_dir or os.environ.get("CANDIDATES_DIR")
                                    or DEFAULT_CANDIDATES_DIR)
        self.candidates: Dict[str, Dict[str, Any]] = {
            c["id"]: c for c in load_catalog(self.candidates_dir)
        }
        self._lock = threading.RLock()
        self.workers: Dict[str, Dict[str, Any]] = {}
        self.rounds: Dict[str, Dict[str, Any]] = {}
        self.current_round_id: Optional[str] = None
        # ---- 领活队列：只保存“就绪/有租约”的任务，与历史轮次规模无关 ----
        # 每个 profile 一条按 enqueue_seq 递增的列表；task 条目在任务终态时移除。
        self._queues: Dict[str, List[Dict[str, Any]]] = {p: [] for p in PROFILE_ORDER}
        # 每个 profile 下处于“有租约”（claimed/running）的任务，用于 O(1) 判定租约超时
        self._leased: Dict[str, Dict[str, Dict[str, Any]]] = {p: {} for p in PROFILE_ORDER}
        self._seq = 0
        # job_id -> job 索引（领取/回传时 O(1) 定位，不再扫描历史轮次）
        self._job_index: Dict[str, Dict[str, Any]] = {}
        # 自测/部署可用环境变量缩短租约（不改变默认 240s 行为）
        self.lease_timeout_seconds = _env_float("LEASE_TIMEOUT_SECONDS", LEASE_TIMEOUT_SECONDS)
        self._last_reap_ts = 0.0

    # ---------- 候选目录 ----------

    def list_candidates(self) -> List[Dict[str, Any]]:
        with self._lock:
            out = []
            for cid, c in self.candidates.items():
                out.append({k: v for k, v in c.items()
                            if k not in ("source_code", "samples", "candidate_dir")})
            return out

    def get_candidate(self, cid: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self.candidates.get(cid)

    def source_view(self, cid: str) -> Optional[Dict[str, Any]]:
        c = self.get_candidate(cid)
        if c is None:
            return None
        return {
            "id": c["id"], "name": c["name"], "version": c["version"],
            "source_file": c["source_file"], "source_code": c["source_code"],
            "source_sha256": c["source_sha256"],
        }

    # ---------- 工作器 ----------

    def _upsert_worker(self, info: Dict[str, Any]) -> Dict[str, Any]:
        wid = info.get("worker_id") or f"{info.get('profile', '?')}-unknown"
        now = time.time()
        prev = self.workers.get(wid, {})
        rec = {
            "worker_id": wid,
            "profile": info.get("profile", prev.get("profile", "")),
            "info": info,
            "registered_at": prev.get("registered_at", now),
            "last_seen": now,
            "jobs_done": prev.get("jobs_done", 0),
        }
        self.workers[wid] = rec
        return rec

    def register_worker(self, info: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            return self._upsert_worker(info)

    def heartbeat(self, info: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            return self._upsert_worker(info)

    def worker_snapshot(self) -> List[Dict[str, Any]]:
        now = time.time()
        with self._lock:
            result = []
            for rec in self.workers.values():
                age = now - rec["last_seen"]
                info = rec.get("info", {})
                result.append({
                    "worker_id": rec["worker_id"],
                    "profile": rec["profile"],
                    "online": age <= WORKER_ONLINE_SECONDS,
                    "last_seen_seconds": int(age),
                    "registered_at": rec["registered_at"],
                    "jobs_done": rec["jobs_done"],
                    "os": info.get("os", {}),
                    "gcc": info.get("gcc", {}),
                    "cc": info.get("cc", "gcc"),
                })
            result.sort(key=lambda w: (w["profile"], w["worker_id"]))
            return result

    # ---------- 轮次与任务 ----------

    def create_round(self, candidate_ids: List[str],
                     delays: Optional[Dict[str, Dict[str, float]]] = None) -> Dict[str, Any]:
        delays = delays or {}
        with self._lock:
            missing = [cid for cid in candidate_ids if cid not in self.candidates]
            if missing:
                raise KeyError(f"未知候选: {', '.join(missing)}")
            # 去重并保持顺序
            seen = set()
            ordered_ids: List[str] = []
            for cid in candidate_ids:
                if cid not in seen:
                    seen.add(cid)
                    ordered_ids.append(cid)
            rid = round_id_now()
            # 秒级时间 + 4 位随机在小概率/自测批量创建时会撞号；保证轮次 id 全局唯一。
            while rid in self.rounds:
                rid = round_id_now()
            now_ts = time.time()
            round_delays: Dict[str, Dict[str, float]] = {}
            jobs: Dict[str, Dict[str, Any]] = {}
            for cid in ordered_ids:
                cdelays = delays.get(cid, {}) or {}
                round_delays[cid] = {}
                for profile in PROFILE_ORDER:
                    try:
                        d = float(cdelays.get(profile, 0) or 0)
                    except (TypeError, ValueError):
                        d = 0.0
                    d = max(0.0, min(MAX_DELAY_SECONDS, d))
                    round_delays[cid][profile] = d
                    jid = short_id("J", 10)
                    job = {
                        "id": jid,
                        "round_id": rid,
                        "candidate_id": cid,
                        "profile": profile,
                        "source_sha256": self.candidates[cid]["source_sha256"],
                        "delay_seconds": d,
                        "status": "queued",
                        "attempts": 0,
                        # 入队序号：全局限定每次创建；租约重派时保持不变，
                        # 保证任务按“最初的排队位置”再次参与认领。
                        "enqueue_seq": self._seq,
                        "created_ts": now_ts,
                        "created_at": utc_now_iso(),
                        "updated_at": utc_now_iso(),
                        "updated_ts": now_ts,
                        "claimed_by": None,
                        "claimed_at": None,
                        "claim_token": None,
                        "leased_ts": None,
                        "started_at": None,
                        "finished_at": None,
                        "result": None,
                    }
                    self._seq += 1
                    jobs[jid] = job
                    self._register_job_locked(job)
            rnd = {
                "id": rid,
                "created_at": utc_now_iso(),
                "created_ts": now_ts,
                "status": "running",
                "candidate_ids": ordered_ids,
                "delays": round_delays,
                "jobs": jobs,
            }
            self.rounds[rid] = rnd
            self.current_round_id = rid
            return self.round_public(rnd)

    # ---- 领活队列辅助（全部在锁内调用；只碰就绪/在租任务，开销与历史无关）----

    def _register_job_locked(self, job: Dict[str, Any]) -> None:
        self._job_index[job["id"]] = job
        self._push_queue_locked(job)

    def _push_queue_locked(self, job: Dict[str, Any]) -> None:
        heapq.heappush(self._queues[job["profile"]],
                       (job["enqueue_seq"], job["id"]))

    def _next_queued_locked(self, profile: str) -> Optional[Dict[str, Any]]:
        """返回该 profile 队列中“最初排队位置”最靠前的就绪任务。

        只访问堆顶，丢弃已终态/失效的陈旧条目（每条最多被丢弃一次），
        因此空轮询与领取下一项的成本不随历史轮次数量增长。
        """
        heap = self._queues[profile]
        while heap:
            _seq, jid = heap[0]
            job = self._job_index.get(jid)
            if job is not None and job["status"] == "queued":
                return job
            heapq.heappop(heap)
        return None

    def _maybe_reap_locked(self, now: Optional[float] = None,
                           profile: Optional[str] = None) -> None:
        """处理租约超时：未用完次数的回到原排队位置，用完次数的记为失败。

        只遍历当前“有租约”的任务（数量与并发试跑数相关，与历史轮次无关）。
        """
        now = time.time() if now is None else now
        profiles = [profile] if profile in PROFILES else list(PROFILE_ORDER)
        for p in profiles:
            for jid, job in list(self._leased[p].items()):
                if job["status"] not in ("claimed", "running"):
                    self._leased[p].pop(jid, None)
                    continue
                leased_ts = job.get("leased_ts") or job.get("updated_ts") or now
                if now - leased_ts <= self.lease_timeout_seconds:
                    continue
                self._leased[p].pop(jid, None)
                job["claim_token"] = None
                job["leased_ts"] = None
                job["result_token"] = None
                if job["attempts"] >= MAX_CLAIM_ATTEMPTS:
                    job["status"] = "failed"
                    job["finish_reason"] = "lease_timeout"
                    job["finished_at"] = utc_now_iso()
                    job["updated_at"] = job["finished_at"]
                    job["updated_ts"] = now
                    job["result"] = {
                        "ok": False,
                        "job_id": job["id"],
                        "round_id": job["round_id"],
                        "candidate_id": job["candidate_id"],
                        "profile": job["profile"],
                        "worker_id": job.get("claimed_by"),
                        "attempts": job["attempts"],
                        "max_attempts": MAX_CLAIM_ATTEMPTS,
                        "failure_reasons": [
                            f"[{job['profile']}] 工作器租约超时且已用完 {MAX_CLAIM_ATTEMPTS} 次尝试，任务判定失败"
                        ],
                        "compile": {"ok": False, "stderr": "lease timeout"},
                        "samples": [],
                        "counts": {"total": 0, "passed": 0, "failed": 0, "skipped": 0},
                    }
                    self._refresh_round_status_locked(job["round_id"])
                else:
                    # 按最初的入队序号重新参与认领（不使用当前时间，避免插到队尾）
                    job["status"] = "queued"
                    job["claimed_by"] = None
                    job["claimed_at"] = None
                    job["updated_at"] = utc_now_iso()
                    job["updated_ts"] = now
                    self._push_queue_locked(job)

    def _reap_throttled_locked(self, now: Optional[float] = None) -> None:
        """查询类接口也及时反映租约超时（最多每秒处理一次，O(在租任务)）。"""
        now = time.time() if now is None else now
        if now - self._last_reap_ts < 1.0:
            return
        self._last_reap_ts = now
        self._maybe_reap_locked(now)

    def claim_job(self, profile: str, worker_id: str) -> Optional[Dict[str, Any]]:
        """为工作器领取下一项任务；同一时刻一笔尝试只会发给一台工作器。"""
        with self._lock:
            now = time.time()
            self._maybe_reap_locked(now, profile)
            self._touch_worker_locked(worker_id, profile)
            job = self._next_queued_locked(profile)
            if job is None:
                return None
            heapq.heappop(self._queues[profile])
            job["status"] = "claimed"
            job["attempts"] += 1
            job["claimed_by"] = worker_id
            job["claimed_at"] = utc_now_iso()
            job["updated_at"] = job["claimed_at"]
            job["updated_ts"] = now
            job["leased_ts"] = now
            # 每次认领发出新的不可猜测凭证；旧租约的凭证随即失效。
            job["claim_token"] = secrets.token_hex(16)
            self._leased[profile][job["id"]] = job
            c = self.candidates[job["candidate_id"]]
            payload = {
                "job_id": job["id"],
                "round_id": job["round_id"],
                "candidate_id": job["candidate_id"],
                "profile": job["profile"],
                "delay_seconds": job["delay_seconds"],
                "worker_id": worker_id,
                "attempt": job["attempts"],
                "max_attempts": MAX_CLAIM_ATTEMPTS,
                "claim_token": job["claim_token"],
                "candidate": {
                    "id": c["id"],
                    "name": c["name"],
                    "version": c["version"],
                    "source_file": c["source_file"],
                    "source_code": c["source_code"],
                    "cc": c["compile"]["cc"],
                    "cflags": c["compile"]["cflags"],
                    "ldflags": c["compile"]["ldflags"],
                },
                "samples": c["samples"],
            }
            return {"job": payload}

    def _lease_matches_locked(self, job: Dict[str, Any], worker_id: str,
                              claim_token: str) -> tuple[bool, str]:
        """校验请求是否来自“当前租约”的持有者。"""
        token = job.get("claim_token") or ""
        if not token or not claim_token or not hmac.compare_digest(token, claim_token):
            return False, "认领凭证失效（租约已过期或已被重新派发），请求已拒绝"
        if job.get("claimed_by") != worker_id:
            return False, "任务当前不属于该工作器，请求已拒绝"
        return True, "ok"

    def start_job(self, job_id: str, worker_id: str, claim_token: str = "") -> tuple[bool, str]:
        with self._lock:
            job = self._find_job_locked(job_id)
            if job is None:
                return False, f"未知任务: {job_id}"
            if job["status"] in TERMINAL_STATUSES:
                return False, "任务已终态（迟到开工不改变进度），请求已拒绝"
            if job["status"] not in ("claimed", "running"):
                return False, "任务当前未处于认领状态（租约已过期或被重派），请求已拒绝"
            ok, msg = self._lease_matches_locked(job, worker_id, claim_token)
            if not ok:
                return False, msg
            now = time.time()
            if job["status"] == "claimed":
                job["status"] = "running"
                job["started_at"] = utc_now_iso()
                job["updated_at"] = job["started_at"]
                job["updated_ts"] = now
                job["leased_ts"] = now
            self._touch_worker_locked(worker_id, job["profile"])
            return True, "ok"

    def submit_result(self, result: Dict[str, Any]) -> tuple[bool, str]:
        with self._lock:
            job_id = result.get("job_id", "")
            job = self._find_job_locked(job_id)
            if job is None:
                return False, f"未知 job_id: {job_id}"
            if result.get("round_id") and result["round_id"] != job["round_id"]:
                return False, "结果 round_id 与任务所属轮次不一致，已拒绝（防止旧轮/串轮结果写入）"
            if result.get("profile") and result["profile"] != job["profile"]:
                return False, "结果 profile 与任务目标环境不一致，已拒绝"
            # 先在锁内认定是否已过期：不依赖 claim 轮询节奏，迟到回传当场判定失效。
            self._maybe_reap_locked(time.time(), job["profile"])
            worker_id = result.get("worker_id") or job.get("claimed_by") or ""
            claim_token = result.get("claim_token") or ""
            if job["status"] in TERMINAL_STATUSES:
                # 同一终态尝试的重复回传（如网络重试）幂等接受，但绝不改写既有结果；
                # 旧租约/旧尝试的迟到回传因凭证失效被拒绝。
                if (claim_token and job.get("result_token")
                        and hmac.compare_digest(job["result_token"], claim_token)
                        and job.get("claimed_by") == worker_id):
                    return True, "任务已终态，重复结果已忽略"
                return False, "任务已终态（迟到结果不改变进度与判定），结果已拒绝"
            if job["status"] not in ("claimed", "running"):
                return False, "任务当前未处于认领状态（租约已过期或被重派），结果已拒绝"
            ok, msg = self._lease_matches_locked(job, worker_id, claim_token)
            if not ok:
                return False, msg
            self._leased[job["profile"]].pop(job["id"], None)
            job["result"] = result
            job["status"] = "succeeded" if result.get("ok") else "failed"
            job["finish_reason"] = "result"
            job["finished_at"] = result.get("finished_at") or utc_now_iso()
            job["updated_at"] = job["finished_at"]
            job["updated_ts"] = time.time()
            # 保留本次（终态）尝试的凭证，仅用于同一尝试的网络重试幂等去重；
            # 之后任何新租约都会签发新凭证，旧尝试永远无法再影响任务。
            job["result_token"] = job["claim_token"]
            job["claim_token"] = None
            if worker_id and worker_id in self.workers:
                self.workers[worker_id]["jobs_done"] += 1
                self.workers[worker_id]["last_seen"] = time.time()
            self._refresh_round_status_locked(job["round_id"])
            return True, "ok"

    def update_delay(self, job_id: str, delay: float) -> tuple[bool, str]:
        with self._lock:
            job = self._find_job_locked(job_id)
            if job is None:
                return False, "未知任务"
            if job["status"] != "queued":
                return False, f"该项已处于 {job['status']} 状态，延迟只能在排队未认领时调整"
            delay = max(0.0, min(MAX_DELAY_SECONDS, float(delay)))
            job["delay_seconds"] = delay
            job["updated_at"] = utc_now_iso()
            job["updated_ts"] = time.time()
            return True, "ok"

    def _touch_worker_locked(self, worker_id: str, profile: str) -> None:
        if worker_id and worker_id in self.workers:
            self.workers[worker_id]["last_seen"] = time.time()
            if profile:
                self.workers[worker_id]["profile"] = profile

    def _find_job_locked(self, job_id: str) -> Optional[Dict[str, Any]]:
        return self._job_index.get(job_id)

    def _refresh_round_status_locked(self, rid: str) -> None:
        rnd = self.rounds.get(rid)
        if rnd is None:
            return
        if all(j["status"] in ("succeeded", "failed") for j in rnd["jobs"].values()):
            rnd["status"] = "done"

    # ---------- 序列化与判定 ----------

    def _job_public(self, job: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": job["id"],
            "round_id": job["round_id"],
            "candidate_id": job["candidate_id"],
            "profile": job["profile"],
            "source_sha256": job["source_sha256"],
            "delay_seconds": job["delay_seconds"],
            "status": job["status"],
            "attempts": job["attempts"],
            "max_attempts": MAX_CLAIM_ATTEMPTS,
            "enqueue_seq": job["enqueue_seq"],
            "created_at": job["created_at"],
            "updated_at": job["updated_at"],
            "claimed_by": job["claimed_by"],
            "claimed_at": job["claimed_at"],
            "started_at": job["started_at"],
            "finished_at": job["finished_at"],
            "finish_reason": job.get("finish_reason"),
            "result": job["result"],
        }

    def candidate_verdict(self, rid: str, cid: str) -> Dict[str, Any]:
        """计算某一轮内某候选在双端的结论（只看本轮 job）。"""
        rnd = self.rounds.get(rid)
        if rnd is None:
            raise KeyError(rid)
        jobs = [j for j in rnd["jobs"].values() if j["candidate_id"] == cid]
        by_profile = {j["profile"]: j for j in jobs}
        reasons: List[str] = []
        downloadable = False
        both_done = len(jobs) == len(PROFILE_ORDER)
        for profile in PROFILE_ORDER:
            job = by_profile.get(profile)
            label = PROFILES[profile]["label"]
            if job is None:
                both_done = False
                reasons.append(f"{label}: 本轮缺少该环境的试跑任务")
                continue
            if job["status"] not in ("succeeded", "failed"):
                both_done = False
                continue
            res = job.get("result") or {}
            if job["status"] == "succeeded" and res.get("ok"):
                continue
            fr = res.get("failure_reasons") or [f"{label}: 试跑未通过"]
            reasons.extend(fr)
        if both_done and not reasons:
            state = "compatible"
            downloadable = True
        elif both_done:
            state = "incompatible"
        else:
            state = "running"
        return {
            "candidate_id": cid,
            "state": state,
            "downloadable": downloadable,
            "reasons": reasons,
            "profiles": {p: self._job_public(by_profile[p]) for p in PROFILE_ORDER if p in by_profile},
        }

    def round_public(self, rnd: Dict[str, Any]) -> Dict[str, Any]:
        jobs_pub = [self._job_public(j) for j in rnd["jobs"].values()]
        # 按候选顺序 + profile 顺序排列
        corder = {cid: i for i, cid in enumerate(rnd["candidate_ids"])}
        jobs_pub.sort(key=lambda j: (corder.get(j["candidate_id"], 99),
                                    PROFILE_ORDER.index(j["profile"])))
        verdicts = {cid: self.candidate_verdict(rnd["id"], cid) for cid in rnd["candidate_ids"]}
        terminal = sum(1 for j in rnd["jobs"].values() if j["status"] in ("succeeded", "failed"))
        passed = sum(1 for j in rnd["jobs"].values() if j["status"] == "succeeded")
        return {
            "id": rnd["id"],
            "created_at": rnd["created_at"],
            "status": rnd["status"],
            "candidate_ids": list(rnd["candidate_ids"]),
            "delays": rnd["delays"],
            "jobs": jobs_pub,
            "verdicts": verdicts,
            "counts": {
                "jobs_total": len(rnd["jobs"]),
                "terminal": terminal,
                "passed": passed,
                "failed": terminal - passed,
            },
        }

    def get_round(self, rid: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            self._reap_throttled_locked()
            rnd = self.rounds.get(rid)
            return self.round_public(rnd) if rnd else None

    def list_rounds(self) -> List[Dict[str, Any]]:
        with self._lock:
            self._reap_throttled_locked()
            out = []
            for rnd in sorted(self.rounds.values(), key=lambda r: r["created_ts"], reverse=True):
                pub = self.round_public(rnd)
                out.append({
                    "id": pub["id"],
                    "created_at": pub["created_at"],
                    "status": pub["status"],
                    "candidate_ids": pub["candidate_ids"],
                    "counts": pub["counts"],
                    "verdicts": {cid: v["state"] for cid, v in pub["verdicts"].items()},
                })
            return out

    def state_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            self._reap_throttled_locked()
            current = None
            if self.current_round_id and self.current_round_id in self.rounds:
                current = self.round_public(self.rounds[self.current_round_id])
            return {
                "server_time": utc_now_iso(),
                "profiles": PROFILES,
                "candidates": self.list_candidates(),
                "workers": self.worker_snapshot(),
                "rounds": self.list_rounds(),
                "current_round_id": self.current_round_id,
                "current_round": current,
                "queue": self._queue_snapshot_locked(),
            }

    def _queue_snapshot_locked(self) -> Dict[str, Any]:
        """领活队列概览（就绪数与在租数），供页面/排障；不必展开历史。"""
        ready = {p: 0 for p in PROFILE_ORDER}
        for p in PROFILE_ORDER:
            for _seq, jid in self._queues[p]:
                job = self._job_index.get(jid)
                if job is not None and job["status"] == "queued":
                    ready[p] += 1
        return {
            "ready": ready,
            "leased": {p: len(self._leased[p]) for p in PROFILE_ORDER},
            "lease_timeout_seconds": self.lease_timeout_seconds,
            "max_attempts": MAX_CLAIM_ATTEMPTS,
        }

    # ---------- 下载放行 ----------

    def verified_bundle(self, rid: str, cid: str) -> Dict[str, Any]:
        """仅当该 round×candidate 双端通过时返回打包所需材料，否则抛 PermissionError。"""
        with self._lock:
            if rid not in self.rounds:
                raise KeyError(rid)
            if cid not in self.candidates:
                raise KeyError(cid)
            # 判定前先让到期租约生效，保证结果/判定/下载资格与租约状态一致。
            self._maybe_reap_locked()
            verdict = self.candidate_verdict(rid, cid)
            if not verdict["downloadable"]:
                raise PermissionError(
                    f"候选 {cid} 在轮次 {rid} 中尚未同时通过 Debian 11 与 Debian 12 试跑"
                )
            c = self.candidates[cid]
            rnd = self.rounds[rid]
            jobs = {j["profile"]: j for j in rnd["jobs"].values() if j["candidate_id"] == cid}
            return {"candidate": c, "round": self.round_public(rnd), "jobs": jobs,
                    "verdict": verdict}


# 模块级单例（FastAPI 依赖中引用）
store = Store()
