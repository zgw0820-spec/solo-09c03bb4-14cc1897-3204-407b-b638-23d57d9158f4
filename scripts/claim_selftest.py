#!/usr/bin/env python3
"""
claim_selftest.py — 长历史下的领活/租约重派/迟到回传自测（不依赖编译器）。

覆盖交付要求：
  1. 空轮询与“领取下一项”的实际耗时在历史轮次量级 0 → 2 万时不随历史增长；
     且领活路径根本不遍历历史轮次（访问计数为 0）；
  2. 长历史下领取顺序仍按最初排队位置（各 profile 独立 FIFO）；
  3. 租约到期后未用完次数的任务按“最初排队位置”重新派发；
     用完尝试次数的任务记为失败，结果写明原因，判定随之不兼容、下载锁定；
  4. 失效租约的迟到开工与迟到结果被拒，不改变任务进度、判定与下载资格；
  5. 并发认领一笔尝试只有一个赢家；
  6. 历史轮次仍可通过 HTTP 查询。

运行：
  python3 scripts/claim_selftest.py            # 默认 20000 条历史轮次
  python3 scripts/claim_selftest.py --history 500
输出：docs/claim-selftest-report.json（结构化结果）
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "web"))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402
from app import main as app_main  # noqa: E402
from app.store import MAX_CLAIM_ATTEMPTS  # noqa: E402

# 必须以 app.main 中使用的同一个 Store 单例为准（直接 import 会拿到另一个实例）
store = app_main.store

V1 = "gw-inspect-v1-stable"
V2 = "gw-inspect-v2-pidfd"
V3 = "gw-inspect-v3-boundary-bug"
PROFILES = ("debian11", "debian12")

CHECKS: List[Dict[str, Any]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append({"name": name, "ok": bool(ok), "detail": detail})
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)
    return bool(ok)


def reset_store() -> None:
    store.rounds.clear()
    store.workers.clear()
    store._job_index.clear()
    for p in PROFILES:
        store._queues[p].clear()
        store._leased[p].clear()
    store._seq = 0
    store.current_round_id = None
    store._last_reap_ts = 0.0
    store.lease_timeout_seconds = 240.0


def seed_history(n: int) -> None:
    """直接建 n 个已完成的轮次作为历史（不占用就绪队列）。"""
    for _ in range(n):
        rnd = store.create_round([V1])
        for job in store.rounds[rnd["id"]]["jobs"].values():
            job["status"] = "succeeded"
            job["result"] = {"ok": True}
        store.rounds[rnd["id"]]["status"] = "done"


def pass_result(job: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "job_id": job["job_id"], "round_id": job["round_id"],
        "candidate_id": (job.get("candidate") or {}).get("id", V1),
        "profile": job["profile"], "worker_id": job["worker_id"],
        "claim_token": job["claim_token"], "ok": True,
        "counts": {"total": 9, "passed": 9, "failed": 0, "skipped": 0},
        "failure_reasons": [],
    }


def measure_claim_cost(client: TestClient, history: int, repeats: int) -> Tuple[float, float, int]:
    """返回 (空轮询平均 ms, 领取下一项 ms, 历史访问计数)。

    profile 队列里只有本轮任务，其余历史任务均已终态。
    """
    class CountingRounds(dict):
        def __init__(self, base: Dict[str, Any]):
            super().__init__(base)
            self.visits = 0

        def values(self):
            self.visits += 1
            return super().values()

        def items(self):
            self.visits += 1
            return super().items()

        def __iter__(self):
            self.visits += 1
            return super().__iter__()

    counting = CountingRounds(store.rounds)
    store.rounds = counting
    try:
        # 空轮询
        t0 = time.perf_counter()
        for i in range(repeats):
            assert client.post("/api/worker/claim",
                               json={"profile": "debian12", "worker_id": f"idle-{i}"}).json()["job"] is None
        empty_ms = (time.perf_counter() - t0) * 1000 / repeats

        # 领取下一项（单条就绪任务，位于 2 万条历史之后）
        store.create_round([V2])
        t0 = time.perf_counter()
        job = client.post("/api/worker/claim",
                          json={"profile": "debian12", "worker_id": "next"}).json()["job"]
        next_ms = (time.perf_counter() - t0) * 1000
        assert job is not None and job["candidate"]["id"] == V2
    finally:
        # 把期间新建轮次交回原始字典（历史仍可查）
        base = dict(counting)
        store.rounds = base
    return empty_ms, next_ms, counting.visits


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--history", type=int, default=20000, help="预先构造的历史轮次数量")
    ap.add_argument("--repeat", type=int, default=200, help="空轮询测量次数")
    args = ap.parse_args()

    reset_store()
    client = TestClient(app)

    # ---- 1. 历史规模 0 → N 的领活耗时（应从历史无关地保持平稳）----
    samples: List[Dict[str, Any]] = []
    for hist in (0, 1000, 5000, args.history):
        reset_store()
        seed_history(hist)
        empty_ms, next_ms, visits = measure_claim_cost(client, hist, args.repeat)
        samples.append({"history_rounds": hist, "empty_poll_ms": round(empty_ms, 3),
                        "claim_next_ms": round(next_ms, 3), "history_visits": visits})
        print(f"  历史 {hist:>6} 轮：空轮询 {empty_ms:.3f} ms/次，领取下一项 {next_ms:.3f} ms，"
              f"历史遍历 {visits} 次", flush=True)
    check("空轮询耗时与历史轮次数量无关（历史遍历计数为 0）",
          all(s["history_visits"] == 0 for s in samples),
          "; ".join(f"{s['history_rounds']}→{s['empty_poll_ms']}ms" for s in samples))
    big = samples[-1]["empty_poll_ms"]
    check(f"{args.history} 条历史下空轮询仍为低毫秒级（含 TestClient 自身开销）", big < 5, f"{big} ms/次")
    check(f"{args.history} 条历史下领取下一项仍为低毫秒级",
          samples[-1]["claim_next_ms"] < 10, f"{samples[-1]['claim_next_ms']} ms")

    # ---- 2. 长历史下仍按最初排队位置派发（各 profile 独立）----
    reset_store()
    seed_history(args.history)
    rounds = [store.create_round([V1])["id"] for _ in range(4)]
    seen = {p: [] for p in PROFILES}
    for _ in range(4):
        for p in PROFILES:
            job = client.post("/api/worker/claim",
                              json={"profile": p, "worker_id": f"w-{p}"}).json()["job"]
            assert job is not None
            seen[p].append(job["round_id"])
            client.post("/api/worker/result", json=pass_result(job))
    check("长历史下各 profile 仍按创建顺序派发", seen["debian11"] == rounds
          and seen["debian12"] == rounds, str({p: len(v) for p, v in seen.items()}))

    # ---- 3. 并发认领：一笔尝试只有一个赢家 ----
    reset_store()
    seed_history(args.history)
    store.create_round([V1, V2, V3])
    barrier = threading.Barrier(8)

    def racer(n: int):
        barrier.wait()
        return store.claim_job("debian11", f"racer-{n}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        got = [g for g in pool.map(racer, range(8)) if g]
    jids = [g["job"]["job_id"] for g in got]
    winners = [g["job"]["worker_id"] for g in got]
    check("并发 8 次认领同一队列：3 个任务各只被领 1 次",
          len(jids) == 3 and len(set(jids)) == 3 and len(set(winners)) == 3,
          f"jids={jids}")

    # ---- 4. 租约重派：按最初位置重新参与；用完次数记为失败 ----
    reset_store()
    seed_history(args.history)
    store.lease_timeout_seconds = 0.05
    rid = store.create_round([V1])["id"]
    dead = client.post("/api/worker/claim",
                       json={"profile": "debian11", "worker_id": "w-dead"}).json()["job"]
    job = store.rounds[rid]["jobs"][dead["job_id"]]
    time.sleep(0.1)
    store._maybe_reap_locked()
    check("租约到期且未用完次数：任务回到排队（仍保留原尝试次数）",
          job["status"] == "queued" and job["attempts"] == 1, f"{job['status']}/{job['attempts']}")
    # 新轮任务插在它之后：重派时必须先拿旧任务（最初排队位置）
    newer = store.create_round([V2])["id"]
    second = client.post("/api/worker/claim",
                         json={"profile": "debian11", "worker_id": "w-live"}).json()["job"]
    check("重派任务按其最初排队位置再次被认领（早于后建轮次）",
          second["job_id"] == job["id"] and second["round_id"] == rid
          and second["attempt"] == 2,
          f"attempt={second['attempt']} job={second['round_id']} newer={newer}")

    # 迟到开工/迟到结果（旧凭证）→ 409，不改变任务状态
    late_start = client.post("/api/worker/start", json={
        "job_id": dead["job_id"], "worker_id": "w-dead",
        "claim_token": dead["claim_token"]})
    late_res = client.post("/api/worker/result", json=pass_result(dead))
    check("失效租约的迟到开工与迟到结果均被拒(409)，任务仍归新尝试",
          late_start.status_code == 409 and late_res.status_code == 409
          and job["status"] == "claimed" and job["attempts"] == 2,
          f"start={late_start.status_code} result={late_res.status_code}")

    # 当前尝试正常完成 → 成功；再迟到旧结果仍被拒
    live_start = client.post("/api/worker/start", json={
        "job_id": second["job_id"], "worker_id": "w-live",
        "claim_token": second["claim_token"]})
    ok_res = client.post("/api/worker/result", json=pass_result(second))
    late_again = client.post("/api/worker/result", json=pass_result(dead))
    check("新尝试正常完成后，旧尝试迟到结果仍被拒且不改写结果",
          live_start.status_code == 200 and ok_res.status_code == 200
          and late_again.status_code == 409 and job["status"] == "succeeded",
          f"live={ok_res.status_code} late={late_again.status_code}")

    # ---- 5. 尝试次数用尽：记为失败，判定不兼容、下载锁定 ----
    reset_store()
    seed_history(args.history)
    store.lease_timeout_seconds = 0.05
    rid = store.create_round([V1])["id"]
    tokens = []
    for attempt in range(1, MAX_CLAIM_ATTEMPTS + 1):
        claimed = client.post("/api/worker/claim",
                              json={"profile": "debian11", "worker_id": f"w-{attempt}"}).json()["job"]
        assert claimed["attempt"] == attempt
        tokens.append(claimed["claim_token"])
        time.sleep(0.1)
        store._maybe_reap_locked()
    job = store.rounds[rid]["jobs"][claimed["job_id"]]
    check(f"{MAX_CLAIM_ATTEMPTS} 次尝试均租约超时 → 任务记为失败并写明原因",
          job["status"] == "failed" and job["finish_reason"] == "lease_timeout"
          and any("用完" in r for r in job["result"]["failure_reasons"]),
          f"{job['status']} attempts={job['attempts']}")
    # 用完次数后不再被派发；迟到旧结果改变不了失败判定
    idle = client.post("/api/worker/claim",
                       json={"profile": "debian11", "worker_id": "w-idle"}).json()["job"]
    late = client.post("/api/worker/result", json=pass_result(claimed))
    check("次数用尽后不再参与认领，迟到结果被拒(409)",
          idle is None and late.status_code == 409 and job["status"] == "failed",
          f"idle={idle} late={late.status_code}")
    # 另一侧正常通过，判定仍不兼容、下载锁定
    other = client.post("/api/worker/claim",
                        json={"profile": "debian12", "worker_id": "w-12"}).json()["job"]
    client.post("/api/worker/result", json=pass_result(other))
    detail = client.get(f"/api/rounds/{rid}").json()["round"]
    dl = client.get(f"/api/rounds/{rid}/candidates/{V1}/download")
    check("累试失败后该轮判定不兼容且下载锁定",
          detail["verdicts"][V1]["state"] == "incompatible" and dl.status_code == 409,
          f"state={detail['verdicts'][V1]['state']} download={dl.status_code}")

    # ---- 6. 历史仍可查（含长历史）----
    reset_store()
    seed_history(args.history)
    seeded_count = len(store.rounds)
    rounds_list = client.get("/api/rounds").json()
    first_id = rounds_list["rounds"][-1]["id"]
    one = client.get(f"/api/rounds/{first_id}").json()["round"]
    state = client.get("/api/state").json()
    check("长历史仍可列出/按轮次查询/出现在状态快照",
          len(rounds_list["rounds"]) == seeded_count and one["status"] == "done"
          and first_id in {r["id"] for r in state["rounds"]},
          f"rounds={len(rounds_list['rounds'])}")
    check("状态快照暴露领活队列参数（就绪/在租/租约/次数上限）",
          state["queue"]["lease_timeout_seconds"] == store.lease_timeout_seconds
          and state["queue"]["max_attempts"] == MAX_CLAIM_ATTEMPTS,
          json.dumps(state["queue"], ensure_ascii=False))

    out = ROOT / "docs" / "claim-selftest-report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    ok_all = all(c["ok"] for c in CHECKS)
    out.write_text(json.dumps({"ok": ok_all, "history_rounds": args.history,
                               "latency_samples": samples, "checks": CHECKS},
                              ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[claim-selftest] 报告已写入 {out}")
    print(f"[claim-selftest] 结论: {'全部通过' if ok_all else '存在失败项'} "
          f"({sum(1 for c in CHECKS if c['ok'])}/{len(CHECKS)})")
    return 0 if ok_all else 1


if __name__ == "__main__":
    raise SystemExit(main())
