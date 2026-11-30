#!/usr/bin/env python3
"""End-to-end drill driver. Assumes the three services are up, either via
`scripts/run_local.sh` or `docker compose up` (same published ports).

Phase 1 (GOAWAY):  old endpoint withholds receipts, 6 packages upload
                   concurrently over the single shared h2 connection, then
                   the old endpoint is told to write GOAWAY + every withheld
                   receipt in one flush. Streams <= last are archived at the
                   old endpoint; streams above it are retransmitted and
                   archived exactly once at the new endpoint. A package with
                   free quota goes straight to the new endpoint.
Phase 1b (segmented): repeat with GOAWAY releasing only one withheld
                   receipt; the rest is let out later by the operator via
                   /control/release.
Phase 2 (drop):    the now-active endpoint withholds, then drops the
                   connection: unreceipted packages come back "unknown".
                   (Archived exactly once, but the gateway cannot know.)

Usage:  python3 scripts/demo_drill.py [--gateway URL] [--old URL] [--new URL]
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import inspect
import json
import sys
import time

import httpx

KiB = 1024


def make_body(tag: str, size: int) -> str:
    return (tag * (size // len(tag) + 1))[:size]


async def post_doc(client, base, doc_id, body):
    resp = await client.post(f"{base}/docs",
                             json={"id": doc_id, "body": body}, timeout=60)
    return resp.status_code, resp.json()


async def wait_until(fn, what, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = fn()
        if inspect.isawaitable(result):
            result = await result
        if result:
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"timed out waiting for: {what}")


async def _count_inflight(client, gateway, n) -> bool:
    s = (await client.get(f"{gateway}/gateway/stats")).json()
    return sum(1 for p in s["packages"].values()
               if p["state"] == "inflight") >= n


async def _archived_count(client, receiver_url, doc_ids) -> int:
    packages = (await client.get(f"{receiver_url}/stats")).json()["packages"]
    return sum(1 for d in doc_ids if packages.get(d, {}).get("count", 0))


async def _all_archived(client, receiver_url, doc_ids) -> bool:
    return await _archived_count(client, receiver_url, doc_ids) == len(doc_ids)


def show(title, obj):
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


async def verify(client, old_url, new_url, specs):
    """Check every package in `specs` is archived exactly once across both
    endpoints, with the right sha256."""
    archives = {}
    for name, url in (("receiver-old", old_url), ("receiver-new", new_url)):
        s = (await client.get(f"{url}/stats")).json()
        for doc_id, info in s["packages"].items():
            archives.setdefault(doc_id, []).append(
                (name, info["count"], info["sha256"]))
    ok = True
    for doc_id, body in specs:
        entries = archives.get(doc_id, [])
        total = sum(c for _, c, _ in entries)
        want = hashlib.sha256(body.encode()).hexdigest()
        good = total == 1 and all(want in hashes for _, _, hashes in entries)
        ok &= good
        print(f"  {doc_id}: archived {total}x -> "
              f"{[(n, c) for n, c, _ in entries]} "
              f"sha256 {'OK' if good else 'MISMATCH'}")
    return ok


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gateway", default="http://127.0.0.1:8000")
    ap.add_argument("--old", default="http://127.0.0.1:19001")
    ap.add_argument("--new", default="http://127.0.0.1:19002")
    args = ap.parse_args()
    run = str(int(time.time()))[-6:]
    failures = []

    async def clean():
        # Receivers first: their reset drops live connections, then the
        # gateway reset reconnects to the first endpoint with a clean ledger.
        for url in (args.old, args.new):
            await client.post(f"{url}/control/reset")
        await client.post(f"{args.gateway}/gateway/reset")

    async with httpx.AsyncClient() as client:
        await clean()

        # ------------------------------------------------ phase 1: GOAWAY
        print(f"\n########## phase 1: GOAWAY + all receipts in one write "
              f"(run id {run}) ##########")
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})
        specs = [(f"p{run}-{i}", make_body(f"pkg{i}-", 4 * KiB))
                 for i in range(1, 7)]
        tasks = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                      doc_id, body))
                 for doc_id, body in specs}

        await wait_until(
            lambda: _count_inflight(client, args.gateway, 6),
            "6 packages in flight")
        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        print("6 packages in flight on the shared h2 connection, "
              f"staged={stats['staging']['current_bytes']}B "
              f"(receipts withheld at receiver-old)")
        await asyncio.sleep(0.5)  # let receiver-old process a few streams

        # GOAWAY plus every withheld receipt in a single wire write: the
        # gateway must treat it exactly like GOAWAY-then-receipts.
        resp = await client.post(f"{args.old}/control/goaway",
                                 json={"receipts": "all"})
        print("GOAWAY (+all withheld receipts) sent by receiver-old:",
              resp.json())

        # A fresh package with quota available goes to the new endpoint.
        fresh = await post_doc(client, args.gateway, f"p{run}-fresh",
                               make_body("fresh-", 1 * KiB))
        print("fresh package result:", fresh[1])

        results = {doc_id: (await t)[1] for doc_id, t in tasks.items()}
        show("upload results", results)
        print("\n-- phase 1 verification --")
        ok = await verify(client, args.old, args.new,
                          specs + [(f"p{run}-fresh", make_body("fresh-", 1 * KiB))])
        if not ok:
            failures.append(("phase 1 archive counts", False))
        bad = [d for d, r in results.items() if r["status"] != "archived"]
        if bad:
            print(f"  FAIL: not archived at old: {bad}")
            failures.append(("phase 1 statuses", False))

        # ------------------------------------- phase 1b: segmented GOAWAY
        print("\n########## phase 1b: GOAWAY + partial receipts, "
              "rest released later ##########")
        await clean()
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})
        specs_b = [(f"r{run}-{i}", make_body(f"seg{i}-", 4 * KiB))
                   for i in range(1, 7)]
        tasks_b = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                        doc_id, body))
                   for doc_id, body in specs_b}
        await wait_until(
            lambda: _count_inflight(client, args.gateway, 6),
            "6 packages in flight (segmented)")
        await asyncio.sleep(0.5)
        # Release only the first withheld receipt together with the GOAWAY;
        # the rest is let out by the operator via /control/release.
        resp = await client.post(f"{args.old}/control/goaway",
                                 json={"receipts": 1})
        print("GOAWAY (+1 withheld receipt) sent by receiver-old:",
              resp.json())
        # A fresh package already goes to the new endpoint although the old
        # receipts are still withheld.
        fresh_b = await post_doc(client, args.gateway, f"r{run}-fresh",
                                 make_body("fresh-", 1 * KiB))
        print("fresh package result before release:", fresh_b[1])
        released = await client.post(f"{args.old}/control/release",
                                     json={"count": 100})
        print("remaining withheld receipts released:", released.json())
        results_b = {doc_id: (await t)[1] for doc_id, t in tasks_b.items()}
        show("segmented upload results", results_b)
        print("\n-- phase 1b verification --")
        ok = await verify(client, args.old, args.new,
                          specs_b + [(f"r{run}-fresh", make_body("fresh-", 1 * KiB))])
        if not ok:
            failures.append(("phase 1b archive counts", False))
        bad = [d for d, r in results_b.items() if r["status"] != "archived"]
        if bad:
            print(f"  FAIL: not archived: {bad}")
            failures.append(("phase 1b statuses", False))

        # --------------------------------------------- phase 2: disconnect
        # No clean here: the point is to drop the *currently active*
        # endpoint (receiver-new after the GOAWAY phases), with receipts
        # withheld, and see the unreceipted packages come back "unknown".
        print("\n########## phase 2: connection drop drill ##########")
        state = (await client.get(f"{args.gateway}/gateway/stats")).json()
        active = state["active_endpoint"]
        print("active endpoint before drop:", active)
        if active != "receiver-new":
            failures.append(("phase 2 active endpoint", False))
        active_url = args.new if active == "receiver-new" else args.old
        await client.post(f"{active_url}/control/withhold",
                          json={"enabled": True})
        specs2 = [(f"q{run}-{i}", make_body(f"drop{i}-", 2 * KiB))
                  for i in range(1, 3)]
        tasks2 = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                       doc_id, body))
                  for doc_id, body in specs2}
        # Wait until the active endpoint has archived both (receipts held).
        await wait_until(
            lambda: _all_archived(client, active_url,
                                  [d for d, _ in specs2]),
            "2 packages archived with withheld receipts")
        closed = await client.post(f"{active_url}/control/disconnect")
        print("active endpoint dropped its connections:", closed.json())
        results2 = {doc_id: (await t)[1] for doc_id, t in tasks2.items()}
        show("upload results after drop", results2)
        print("\n-- phase 2 verification --")
        # The packages really were archived at the active endpoint; the
        # gateway cannot know -> "unknown" is the honest answer.
        ok = await verify(client, args.old, args.new, specs2)
        if not ok:
            failures.append(("phase 2 archive counts", False))
        unknown = [d for d, r in results2.items() if r["status"] == "unknown"]
        if sorted(unknown) != sorted(d for d, _ in specs2):
            print(f"  FAIL: expected all dropped packages unknown, got {unknown}")
            failures.append(("phase 2 statuses", False))
        else:
            print(f"  all dropped packages reported unknown: {sorted(unknown)}")

        # ------------------------------------------------------ overview
        overview = (await client.get(f"{args.gateway}/gateway/overview")).json()
        show("gateway + receivers overview", overview)
        peak = overview["gateway"]["staging"]["peak_bytes"]
        cur = overview["gateway"]["staging"]["current_bytes"]
        print(f"\ngateway staging peak={peak}B current={cur}B")
        if cur != 0:
            failures.append(("staging drained", False))
        if failures:
            print("\nDRILL FAILED:", failures)
            sys.exit(1)
        print("\nDRILL OK")


if __name__ == "__main__":
    asyncio.run(main())
