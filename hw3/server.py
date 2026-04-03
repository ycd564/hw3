import argparse
import json
import os
import random
import signal
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import requests
from flask import Flask, jsonify, request

REQUEST_TIMEOUT = 1.2
HEARTBEAT_INTERVAL = 1.0
LEADER_TIMEOUT = 3.0
SYNC_INTERVAL = 2.0
ELECTION_WAIT = 3.0


def ts() -> str:
    return time.strftime("%H:%M:%S")


def parse_peers(raw: str) -> Dict[int, str]:
    peers: Dict[int, str] = {}
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        if "=" not in token:
            raise ValueError(f"bad peer token '{token}', expected id=host:port")
        left, right = token.split("=", 1)
        node_id = int(left.strip())
        addr = right.strip()
        if ":" not in addr:
            raise ValueError(f"bad address '{addr}', expected host:port")
        peers[node_id] = addr
    if not peers:
        raise ValueError("no peers configured")
    return peers


class ReplicaServer:
    def __init__(
        self,
        host: str,
        port: int,
        node_id: int,
        peers: Dict[int, str],
        nw: int,
        nr: int,
        data_dir: str,
        heartbeat_interval: float = HEARTBEAT_INTERVAL,
        leader_timeout: float = LEADER_TIMEOUT,
        sync_interval: float = SYNC_INTERVAL,
    ):
        self.host = host
        self.port = port
        self.node_id = node_id
        self.peers = peers
        self.peer_ids = sorted(peers.keys())
        self.n = len(self.peers)
        self.nw = nw
        self.nr = nr
        self.heartbeat_interval = heartbeat_interval
        self.leader_timeout = leader_timeout
        self.sync_interval = sync_interval

        self.state_lock = threading.RLock()
        self.write_lock = threading.Lock()
        self.election_lock = threading.Lock()
        self.coordinator_event = threading.Event()
        self.shutdown_event = threading.Event()

        self.leader_id: Optional[int] = None
        self.election_in_progress = False

        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.state_file = os.path.join(self.data_dir, f"replica_{self.node_id}.json")

        self.store: Dict[str, Dict[str, Any]] = {}
        self.commit_log: List[Dict[str, Any]] = []
        self.log_by_seq: Dict[int, Dict[str, Any]] = {}
        self.vector_clock: Dict[str, int] = {}
        self.commit_seq = 0
        self.load_state()

        self.app = Flask(__name__)
        self._register_routes()

    def log(self, message: str) -> None:
        print(f"{ts()} [node={self.node_id} port={self.port}] {message}", flush=True)

    # Vector clock helpers
    def _normalize_vector_clock(self, clock: Any) -> Dict[str, int]:
        out: Dict[str, int] = {}
        if not isinstance(clock, dict):
            return out
        for key, value in clock.items():
            try:
                k = str(int(key))
            except Exception:
                k = str(key)
            try:
                v = int(value)
            except Exception:
                continue
            if v < 0:
                v = 0
            out[k] = max(out.get(k, 0), v)
        return out

    def _merge_vector_clock(self, a: Dict[str, int], b: Dict[str, int]) -> Dict[str, int]:
        out = self._normalize_vector_clock(a)
        for k, v in self._normalize_vector_clock(b).items():
            out[k] = max(out.get(k, 0), v)
        return out

    def _vector_clock_version(self, clock: Dict[str, int]) -> int:
        return sum(self._normalize_vector_clock(clock).values())

    def _vc_relation(self, a: Dict[str, int], b: Dict[str, int]) -> str:
        na = self._normalize_vector_clock(a)
        nb = self._normalize_vector_clock(b)
        keys = set(na.keys()) | set(nb.keys())

        a_greater = False
        b_greater = False
        for k in keys:
            av = na.get(k, 0)
            bv = nb.get(k, 0)
            if av > bv:
                a_greater = True
            elif bv > av:
                b_greater = True

        if not a_greater and not b_greater:
            return "eq"
        if a_greater and not b_greater:
            return "gt"
        if b_greater and not a_greater:
            return "lt"
        return "concurrent"

    # Persistence
    def load_state(self) -> None:
        if not os.path.exists(self.state_file):
            self.log("state file not found, starting from empty state")
            return

        try:
            with open(self.state_file, "r", encoding="utf-8") as f:
                data = json.load(f)

            seq = int(data.get("commit_seq", 0))
            self.vector_clock = self._normalize_vector_clock(data.get("vector_clock", {}))

            raw_store = data.get("store", {})
            normalized_store: Dict[str, Dict[str, Any]] = {}
            for key, item in raw_store.items():
                key = str(key)
                leader_id = int(item.get("leader_id", self.node_id))

                if "vector_clock" in item:
                    vc = self._normalize_vector_clock(item.get("vector_clock", {}))
                else:
                    legacy_ver = int(item.get("key_version", 0))
                    vc = {str(leader_id): legacy_ver} if legacy_ver > 0 else {}

                normalized_store[key] = {
                    "value": item.get("value", ""),
                    "vector_clock": vc,
                    "seq": int(item.get("seq", 0)),
                    "leader_id": leader_id,
                }
                self.vector_clock = self._merge_vector_clock(self.vector_clock, vc)

            log_entries = data.get("commit_log", [])
            by_seq: Dict[int, Dict[str, Any]] = {}
            for raw in log_entries:
                entry = self._normalize_entry(raw)
                by_seq[entry["seq"]] = entry
                self.vector_clock = self._merge_vector_clock(self.vector_clock, entry["vector_clock"])
            normalized_log = [by_seq[s] for s in sorted(by_seq.keys())]

            self.store = normalized_store
            self.commit_log = normalized_log
            self.log_by_seq = {entry["seq"]: entry for entry in normalized_log}
            self.commit_seq = max(
                seq,
                max(self.log_by_seq.keys(), default=0),
                max((v["seq"] for v in self.store.values()), default=0),
            )
            self.log(
                f"loaded persisted state (commit_seq={self.commit_seq}, keys={len(self.store)}, vc={self.vector_clock})"
            )
        except Exception as exc:
            self.log(f"failed to load state, starting empty. reason={exc}")
            self.store = {}
            self.commit_log = []
            self.log_by_seq = {}
            self.vector_clock = {}
            self.commit_seq = 0

    def _persist_state_locked(self) -> None:
        payload = {
            "commit_seq": self.commit_seq,
            "vector_clock": self.vector_clock,
            "store": self.store,
            "commit_log": self.commit_log,
        }
        tmp = f"{self.state_file}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, sort_keys=True)
        os.replace(tmp, self.state_file)

    # Entry and state operations
    def _normalize_entry(self, raw: Dict[str, Any]) -> Dict[str, Any]:
        leader_id = int(raw.get("leader_id", self.node_id))
        vector_clock = raw.get("vector_clock")
        if vector_clock is None:
            legacy_ver = int(raw.get("key_version", 0))
            vector_clock = {str(leader_id): legacy_ver} if legacy_ver > 0 else {}

        return {
            "seq": int(raw["seq"]),
            "key": str(raw["key"]),
            "value": raw.get("value", ""),
            "vector_clock": self._normalize_vector_clock(vector_clock),
            "leader_id": leader_id,
            "timestamp": float(raw.get("timestamp", time.time())),
        }

    def _is_entry_newer(self, entry: Dict[str, Any], existing: Dict[str, Any]) -> bool:
        rel = self._vc_relation(entry["vector_clock"], existing["vector_clock"])
        if rel == "gt":
            return True
        if rel == "lt":
            return False

        if int(entry["seq"]) != int(existing["seq"]):
            return int(entry["seq"]) > int(existing["seq"])
        return int(entry.get("leader_id", 0)) >= int(existing.get("leader_id", 0))

    def _apply_entry_locked(self, raw_entry: Dict[str, Any], persist: bool) -> bool:
        entry = self._normalize_entry(raw_entry)
        seq = entry["seq"]
        key = entry["key"]

        existing = self.store.get(key)
        should_update_key = existing is None or self._is_entry_newer(entry, existing)
        if should_update_key:
            self.store[key] = {
                "value": entry["value"],
                "vector_clock": entry["vector_clock"],
                "seq": entry["seq"],
                "leader_id": entry["leader_id"],
            }

        if seq not in self.log_by_seq:
            self.log_by_seq[seq] = entry
            self.commit_log.append(entry)
            self.commit_log.sort(key=lambda x: x["seq"])

        self.commit_seq = max(self.commit_seq, seq)
        self.vector_clock = self._merge_vector_clock(self.vector_clock, entry["vector_clock"])

        if persist:
            self._persist_state_locked()

        return should_update_key

    def apply_entry(self, raw_entry: Dict[str, Any], persist: bool = True) -> bool:
        with self.state_lock:
            return self._apply_entry_locked(raw_entry, persist)

    def snapshot_locked(self) -> Dict[str, Any]:
        return {
            "commit_seq": self.commit_seq,
            "vector_clock": self.vector_clock,
            "store": self.store,
            "commit_log": self.commit_log,
        }

    def replace_state(self, snapshot: Dict[str, Any]) -> None:
        with self.state_lock:
            incoming_log = [self._normalize_entry(e) for e in snapshot.get("commit_log", [])]
            incoming_log.sort(key=lambda x: x["seq"])
            self.commit_log = incoming_log
            self.log_by_seq = {entry["seq"]: entry for entry in incoming_log}

            normalized_store: Dict[str, Dict[str, Any]] = {}
            for key, item in snapshot.get("store", {}).items():
                key = str(key)
                leader_id = int(item.get("leader_id", self.node_id))
                vc = self._normalize_vector_clock(item.get("vector_clock", {}))
                if not vc and "key_version" in item:
                    legacy_ver = int(item.get("key_version", 0))
                    vc = {str(leader_id): legacy_ver} if legacy_ver > 0 else {}

                normalized_store[key] = {
                    "value": item.get("value", ""),
                    "vector_clock": vc,
                    "seq": int(item.get("seq", 0)),
                    "leader_id": leader_id,
                }

            self.store = normalized_store
            self.commit_seq = int(snapshot.get("commit_seq", 0))
            self.vector_clock = self._normalize_vector_clock(snapshot.get("vector_clock", {}))

            for item in self.store.values():
                self.commit_seq = max(self.commit_seq, int(item["seq"]))
                self.vector_clock = self._merge_vector_clock(self.vector_clock, item["vector_clock"])

            if self.log_by_seq:
                self.commit_seq = max(self.commit_seq, max(self.log_by_seq.keys()))
            for entry in self.commit_log:
                self.vector_clock = self._merge_vector_clock(self.vector_clock, entry["vector_clock"])

            self._persist_state_locked()

    def local_value(self, key: str) -> Dict[str, Any]:
        with self.state_lock:
            item = self.store.get(key)
            if not item:
                return {
                    "ok": True,
                    "node_id": self.node_id,
                    "found": False,
                    "key": key,
                    "value": "",
                    "vector_clock": {},
                    "version": 0,
                    "seq": self.commit_seq,
                }

            vc = self._normalize_vector_clock(item["vector_clock"])
            return {
                "ok": True,
                "node_id": self.node_id,
                "found": True,
                "key": key,
                "value": item["value"],
                "vector_clock": vc,
                "version": self._vector_clock_version(vc),
                "seq": item["seq"],
            }

    # Networking helpers
    def _url(self, node_id: int, path: str) -> str:
        return f"http://{self.peers[node_id]}{path}"

    def _safe_get(
        self,
        node_id: int,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        timeout: float = REQUEST_TIMEOUT,
    ) -> Optional[Dict[str, Any]]:
        try:
            r = requests.get(self._url(node_id, path), params=params, timeout=timeout)
            if r.status_code != 200:
                return None
            return r.json()
        except Exception:
            return None

    def _safe_post(
        self,
        node_id: int,
        path: str,
        payload: Dict[str, Any],
        timeout: float = REQUEST_TIMEOUT,
    ) -> Optional[Dict[str, Any]]:
        try:
            r = requests.post(self._url(node_id, path), json=payload, timeout=timeout)
            if r.status_code != 200:
                return None
            return r.json()
        except Exception:
            return None

    # Leader election (Bully)
    def set_leader(self, leader_id: Optional[int], reason: str) -> None:
        old = self.leader_id
        self.leader_id = leader_id
        if old != leader_id:
            self.log(f"leader updated from {old} to {leader_id} ({reason})")

    def trigger_election(self, reason: str) -> None:
        with self.election_lock:
            if self.election_in_progress or self.shutdown_event.is_set():
                return
            self.election_in_progress = True
            self.coordinator_event.clear()
        threading.Thread(target=self._run_election, args=(reason,), daemon=True).start()

    def _run_election(self, reason: str) -> None:
        self.log(f"starting Bully election ({reason})")

        higher_ids = [node_id for node_id in self.peer_ids if node_id > self.node_id]
        got_ok = False

        for node_id in higher_ids:
            resp = self._safe_post(node_id, "/internal/election", {"candidate_id": self.node_id})
            if resp and resp.get("ok"):
                got_ok = True

        if not got_ok:
            self._become_leader("no higher-id reply")
            with self.election_lock:
                self.election_in_progress = False
            return

        announced = self.coordinator_event.wait(ELECTION_WAIT)
        with self.election_lock:
            self.election_in_progress = False

        if not announced:
            self.log("coordinator announcement timeout, retrying election")
            self.trigger_election("coordinator timeout")

    def _become_leader(self, reason: str) -> None:
        self.set_leader(self.node_id, f"won election ({reason})")
        self.coordinator_event.set()
        self._catch_up_if_needed()

        for node_id in self.peer_ids:
            if node_id == self.node_id:
                continue
            self._safe_post(node_id, "/internal/coordinator", {"leader_id": self.node_id})

        self.log("acting as leader")

    # Restore protocol
    def _state_is_newer(
        self,
        seq_a: int,
        vc_a: Dict[str, int],
        seq_b: int,
        vc_b: Dict[str, int],
    ) -> bool:
        if seq_a != seq_b:
            return seq_a > seq_b

        rel = self._vc_relation(vc_a, vc_b)
        if rel == "gt":
            return True
        if rel == "lt" or rel == "eq":
            return False

        return self._vector_clock_version(vc_a) > self._vector_clock_version(vc_b)

    def _catch_up_if_needed(self) -> None:
        with self.state_lock:
            best_seq = self.commit_seq
            best_vc = dict(self.vector_clock)
        best_node = self.node_id

        for node_id in self.peer_ids:
            if node_id == self.node_id:
                continue
            summary = self._safe_get(node_id, "/internal/summary")
            if not summary or not summary.get("ok"):
                continue
            seq = int(summary.get("commit_seq", 0))
            vc = self._normalize_vector_clock(summary.get("vector_clock", {}))
            if self._state_is_newer(seq, vc, best_seq, best_vc):
                best_seq = seq
                best_vc = vc
                best_node = node_id

        if best_node == self.node_id:
            return

        snapshot_resp = self._safe_get(best_node, "/internal/snapshot")
        if not snapshot_resp or not snapshot_resp.get("ok"):
            return

        self.replace_state(snapshot_resp["snapshot"])
        self.log(
            f"leader catch-up complete by copying node {best_node} state (commit_seq={best_seq}, vc={best_vc})"
        )

    def restore_from_leader(self) -> bool:
        leader_id = self.leader_id
        if leader_id is None or leader_id == self.node_id:
            return False

        summary = self._safe_get(leader_id, "/internal/summary")
        if not summary or not summary.get("ok"):
            return False

        leader_seq = int(summary.get("commit_seq", 0))
        leader_vc = self._normalize_vector_clock(summary.get("vector_clock", {}))

        with self.state_lock:
            local_seq = self.commit_seq
            local_vc = dict(self.vector_clock)

        rel = self._vc_relation(local_vc, leader_vc)
        if local_seq == leader_seq and rel == "eq":
            return True

        if local_seq > leader_seq or rel in ("gt", "concurrent"):
            snapshot_resp = self._safe_get(leader_id, "/internal/snapshot")
            if not snapshot_resp or not snapshot_resp.get("ok"):
                return False
            self.replace_state(snapshot_resp["snapshot"])
            self.log(
                f"rollback restore completed (local_seq={local_seq}, local_vc={local_vc} -> leader_seq={leader_seq}, leader_vc={leader_vc})"
            )
            return True

        diff_resp = self._safe_get(leader_id, "/internal/diff", params={"from_seq": local_seq})
        if diff_resp and diff_resp.get("ok"):
            entries = diff_resp.get("entries", [])
            if entries:
                with self.state_lock:
                    for entry in entries:
                        self._apply_entry_locked(entry, persist=False)
                    self._persist_state_locked()
                self.log(
                    f"restore copied {len(entries)} entries from leader (seq {local_seq}->{self.commit_seq})"
                )

            with self.state_lock:
                now_seq = self.commit_seq
                now_vc = dict(self.vector_clock)
            if now_seq == leader_seq and self._vc_relation(now_vc, leader_vc) == "eq":
                return True

        snapshot_resp = self._safe_get(leader_id, "/internal/snapshot")
        if snapshot_resp and snapshot_resp.get("ok"):
            self.replace_state(snapshot_resp["snapshot"])
            self.log("restore used full snapshot fallback")
            return True

        return False

    # Background loops
    def _failure_detector_loop(self) -> None:
        misses = 0
        while not self.shutdown_event.is_set():
            time.sleep(self.heartbeat_interval)

            if self.leader_id is None:
                self.trigger_election("no leader known")
                continue

            if self.leader_id == self.node_id:
                misses = 0
                continue

            pong = self._safe_get(self.leader_id, "/internal/ping")
            if pong and pong.get("ok"):
                misses = 0
                continue

            misses += 1
            if misses * self.heartbeat_interval >= self.leader_timeout:
                self.log("leader appears unresponsive")
                self.trigger_election("leader timeout")
                misses = 0

    def _sync_loop(self) -> None:
        while not self.shutdown_event.is_set():
            time.sleep(self.sync_interval)
            if self.leader_id is None or self.leader_id == self.node_id:
                continue
            self.restore_from_leader()

    def start_background_tasks(self) -> None:
        threading.Thread(target=self._failure_detector_loop, daemon=True).start()
        threading.Thread(target=self._sync_loop, daemon=True).start()
        self.trigger_election("startup")

    # Write quorum and commit
    def _collect_prepare_votes(self, key: str, value: Any, vector_clock: Dict[str, int]) -> int:
        votes = 1
        payload = {
            "leader_id": self.node_id,
            "key": key,
            "value": value,
            "vector_clock": vector_clock,
        }

        for node_id in self.peer_ids:
            if node_id == self.node_id:
                continue
            resp = self._safe_post(node_id, "/internal/prepare", payload)
            if resp and resp.get("ok"):
                votes += 1
        return votes

    def _broadcast_commit(self, entry: Dict[str, Any]) -> int:
        acks = 1
        payload = {"entry": entry}
        for node_id in self.peer_ids:
            if node_id == self.node_id:
                continue
            resp = self._safe_post(node_id, "/internal/commit", payload)
            if resp and resp.get("ok"):
                acks += 1
        return acks

    def handle_add_update(self, key: str, value: Any) -> Dict[str, Any]:
        if self.leader_id != self.node_id:
            leader_id = self.leader_id
            if leader_id is None:
                self.trigger_election("write request with no leader")
                return {
                    "ok": False,
                    "error": "no leader known",
                    "status": 503,
                }

            try:
                r = requests.post(
                    self._url(leader_id, "/add_update"),
                    json={"key": key, "value": value},
                    timeout=REQUEST_TIMEOUT * 2,
                )
                payload = r.json()
                payload["status"] = r.status_code
                return payload
            except Exception:
                self.trigger_election("forwarding failed")
                deadline = time.time() + 2.5
                while time.time() < deadline:
                    if self.leader_id is not None:
                        break
                    time.sleep(0.1)

                if self.leader_id == self.node_id:
                    return self.handle_add_update(key, value)

                if self.leader_id is not None and self.leader_id != leader_id:
                    try:
                        r = requests.post(
                            self._url(self.leader_id, "/add_update"),
                            json={"key": key, "value": value},
                            timeout=REQUEST_TIMEOUT * 2,
                        )
                        payload = r.json()
                        payload["status"] = r.status_code
                        return payload
                    except Exception:
                        pass

                return {
                    "ok": False,
                    "error": "leader unreachable",
                    "status": 502,
                }

        with self.write_lock:
            with self.state_lock:
                candidate_clock = dict(self.vector_clock)
                me = str(self.node_id)
                candidate_clock[me] = int(candidate_clock.get(me, 0)) + 1
                next_seq = self.commit_seq + 1

            votes = self._collect_prepare_votes(key, value, candidate_clock)
            if votes < self.nw:
                self.log(
                    f"write denied for key={key}: quorum not reached (votes={votes}, required={self.nw})"
                )
                return {
                    "ok": False,
                    "error": "write quorum not reached",
                    "votes": votes,
                    "required": self.nw,
                    "status": 503,
                }

            entry = {
                "seq": next_seq,
                "key": key,
                "value": value,
                "vector_clock": candidate_clock,
                "leader_id": self.node_id,
                "timestamp": time.time(),
            }
            self.apply_entry(entry, persist=True)
            acks = self._broadcast_commit(entry)
            self.log(
                f"committed key={key} value={value} seq={next_seq} with votes={votes}, commit_acks={acks}, vc={candidate_clock}"
            )
            return {
                "ok": True,
                "key": key,
                "value": value,
                "seq": next_seq,
                "vector_clock": candidate_clock,
                "version": self._vector_clock_version(candidate_clock),
                "votes": votes,
                "required": self.nw,
                "commit_acks": acks,
                "leader_id": self.node_id,
                "status": 200,
            }

    # Read quorum
    def _fetch_value(self, node_id: int, key: str) -> Optional[Dict[str, Any]]:
        if node_id == self.node_id:
            return self.local_value(key)
        return self._safe_get(node_id, "/internal/value", params={"key": key})

    def _sample_read_quorum(self, key: str) -> List[Dict[str, Any]]:
        ids = self.peer_ids[:]
        random.shuffle(ids)
        responses: List[Dict[str, Any]] = []

        for node_id in ids:
            value = self._fetch_value(node_id, key)
            if not value or not value.get("ok"):
                continue
            responses.append(value)
            if len(responses) >= self.nr:
                break

        return responses

    def _value_signature(self, item: Dict[str, Any]) -> Tuple[bool, Any, Tuple[Tuple[str, int], ...]]:
        vc = self._normalize_vector_clock(item.get("vector_clock", {}))
        return (
            bool(item.get("found", False)),
            item.get("value", ""),
            tuple(sorted(vc.items())),
        )

    def _response_is_newer(self, a: Dict[str, Any], b: Dict[str, Any]) -> bool:
        a_found = bool(a.get("found", False))
        b_found = bool(b.get("found", False))

        if a_found and not b_found:
            return True
        if b_found and not a_found:
            return False

        a_vc = self._normalize_vector_clock(a.get("vector_clock", {}))
        b_vc = self._normalize_vector_clock(b.get("vector_clock", {}))
        rel = self._vc_relation(a_vc, b_vc)
        if rel == "gt":
            return True
        if rel == "lt":
            return False

        a_seq = int(a.get("seq", 0))
        b_seq = int(b.get("seq", 0))
        if a_seq != b_seq:
            return a_seq > b_seq

        return int(a.get("node_id", 0)) >= int(b.get("node_id", 0))

    def _pick_latest_response(self, responses: List[Dict[str, Any]]) -> Dict[str, Any]:
        best = responses[0]
        for item in responses[1:]:
            if self._response_is_newer(item, best):
                best = item
        return best

    def _trigger_sample_sync(self, responses: List[Dict[str, Any]]) -> None:
        for item in responses:
            node_id = int(item["node_id"])
            if node_id == self.node_id:
                self.restore_from_leader()
                continue
            self._safe_post(node_id, "/internal/sync_now", {})

    def handle_read(self, key: str) -> Dict[str, Any]:
        attempt = 0
        while True:
            attempt += 1
            responses = self._sample_read_quorum(key)
            if len(responses) < self.nr:
                return {
                    "ok": False,
                    "error": "read quorum not reached",
                    "received": len(responses),
                    "required": self.nr,
                    "attempts": attempt,
                    "status": 503,
                }

            signatures = {self._value_signature(r) for r in responses}
            if len(signatures) == 1:
                out = responses[0]
                vc = self._normalize_vector_clock(out.get("vector_clock", {}))
                return {
                    "ok": True,
                    "key": key,
                    "value": out.get("value", "") if out.get("found") else "",
                    "vector_clock": vc,
                    "version": self._vector_clock_version(vc),
                    "attempts": attempt,
                    "quorum_nodes": [int(r["node_id"]) for r in responses],
                    "status": 200,
                }

            latest = self._pick_latest_response(responses)
            self.log(
                f"read disagreement on key={key}; attempt={attempt}; latest candidate value={latest.get('value')} vc={latest.get('vector_clock')}"
            )
            self._trigger_sample_sync(responses)
            time.sleep(0.4)

    # HTTP API
    def _register_routes(self) -> None:
        app = self.app

        @app.get("/health")
        def health() -> Any:
            return jsonify({"ok": True, "node_id": self.node_id, "port": self.port})

        @app.get("/status")
        def status() -> Any:
            with self.state_lock:
                return jsonify(
                    {
                        "ok": True,
                        "node_id": self.node_id,
                        "leader_id": self.leader_id,
                        "is_leader": self.leader_id == self.node_id,
                        "N": self.n,
                        "Nw": self.nw,
                        "Nr": self.nr,
                        "commit_seq": self.commit_seq,
                        "vector_clock": self.vector_clock,
                        "keys": sorted(self.store.keys()),
                    }
                )

        @app.get("/state")
        def state() -> Any:
            with self.state_lock:
                return jsonify(
                    {
                        "ok": True,
                        "node_id": self.node_id,
                        "leader_id": self.leader_id,
                        "commit_seq": self.commit_seq,
                        "vector_clock": self.vector_clock,
                        "store": self.store,
                    }
                )

        @app.post("/add_update")
        def add_update() -> Any:
            body = request.get_json(force=True, silent=True) or {}
            if "key" not in body:
                return jsonify({"ok": False, "error": "missing key"}), 400
            result = self.handle_add_update(str(body["key"]), body.get("value", ""))
            status = int(result.pop("status", 200))
            return jsonify(result), status

        @app.get("/read")
        def read() -> Any:
            key = request.args.get("key", "")
            result = self.handle_read(key)
            status = int(result.pop("status", 200))
            return jsonify(result), status

        @app.get("/internal/ping")
        def internal_ping() -> Any:
            return jsonify({"ok": True, "node_id": self.node_id, "leader_id": self.leader_id})

        @app.post("/internal/election")
        def internal_election() -> Any:
            body = request.get_json(force=True, silent=True) or {}
            candidate_id = int(body.get("candidate_id", -1))

            if self.node_id > candidate_id:
                self.trigger_election(f"received election from lower-id node {candidate_id}")
                return jsonify({"ok": True, "node_id": self.node_id})
            return jsonify({"ok": False, "node_id": self.node_id})

        @app.post("/internal/coordinator")
        def internal_coordinator() -> Any:
            body = request.get_json(force=True, silent=True) or {}
            leader_id = int(body.get("leader_id"))
            self.set_leader(leader_id, "coordinator announcement")
            self.coordinator_event.set()
            with self.election_lock:
                self.election_in_progress = False
            if leader_id != self.node_id:
                self.restore_from_leader()
            return jsonify({"ok": True, "node_id": self.node_id, "leader_id": self.leader_id})

        @app.post("/internal/prepare")
        def internal_prepare() -> Any:
            body = request.get_json(force=True, silent=True) or {}
            leader_id = int(body.get("leader_id", -1))

            if self.leader_id is None:
                self.set_leader(leader_id, "prepare: learn leader")
                return jsonify({"ok": True, "node_id": self.node_id})

            if leader_id == self.leader_id:
                return jsonify({"ok": True, "node_id": self.node_id})

            if leader_id > self.leader_id:
                self.set_leader(leader_id, "prepare: adopt higher-id leader")
                return jsonify({"ok": True, "node_id": self.node_id})

            return jsonify({"ok": False, "node_id": self.node_id, "error": "leader mismatch"})

        @app.post("/internal/commit")
        def internal_commit() -> Any:
            body = request.get_json(force=True, silent=True) or {}
            entry = body.get("entry")
            if not entry:
                return jsonify({"ok": False, "error": "missing entry"}), 400

            leader_id = int(entry.get("leader_id", -1))
            if leader_id >= 0 and (self.leader_id is None or leader_id > self.leader_id):
                self.set_leader(leader_id, "commit: adopt leader")

            self.apply_entry(entry, persist=True)
            return jsonify({"ok": True, "node_id": self.node_id, "commit_seq": self.commit_seq})

        @app.get("/internal/value")
        def internal_value() -> Any:
            key = request.args.get("key", "")
            return jsonify(self.local_value(key))

        @app.get("/internal/summary")
        def internal_summary() -> Any:
            with self.state_lock:
                return jsonify(
                    {
                        "ok": True,
                        "node_id": self.node_id,
                        "commit_seq": self.commit_seq,
                        "vector_clock": self.vector_clock,
                        "size": len(self.store),
                    }
                )

        @app.get("/internal/diff")
        def internal_diff() -> Any:
            try:
                from_seq = int(request.args.get("from_seq", "0"))
            except ValueError:
                return jsonify({"ok": False, "error": "bad from_seq"}), 400

            with self.state_lock:
                entries = [e for e in self.commit_log if e["seq"] > from_seq]
            return jsonify({"ok": True, "entries": entries})

        @app.get("/internal/snapshot")
        def internal_snapshot() -> Any:
            with self.state_lock:
                snap = self.snapshot_locked()
            return jsonify({"ok": True, "snapshot": snap})

        @app.post("/internal/sync_now")
        def internal_sync_now() -> Any:
            success = self.restore_from_leader()
            return jsonify({"ok": True, "synced": success, "commit_seq": self.commit_seq})

    def run(self) -> None:
        self.start_background_tasks()

        def on_signal(_signum: int, _frame: Any) -> None:
            self.shutdown_event.set()

        signal.signal(signal.SIGINT, on_signal)
        signal.signal(signal.SIGTERM, on_signal)

        self.log(
            f"starting HTTP server at {self.host}:{self.port} with N={self.n}, Nw={self.nw}, Nr={self.nr}"
        )
        self.app.run(
            host=self.host,
            port=self.port,
            debug=False,
            use_reloader=False,
            threaded=True,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replicated key-value server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--id", type=int, required=True, help="unique replica id")
    parser.add_argument(
        "--peers",
        required=True,
        help="comma-separated id=host:port entries, e.g. 1=127.0.0.1:5001,2=127.0.0.1:5002",
    )
    parser.add_argument("--nw", type=int, default=0, help="write quorum size")
    parser.add_argument("--nr", type=int, default=0, help="read quorum size")
    parser.add_argument("--data-dir", default="./data")

    parser.add_argument("--zookeeper", default="", help="unused, kept for compatibility")
    parser.add_argument("--zookeeper_port", type=int, default=2181, help="unused")

    return parser.parse_args()


def main() -> None:
    args = parse_args()
    peers = parse_peers(args.peers)
    if args.id not in peers:
        peers[args.id] = f"{args.host}:{args.port}"

    n = len(peers)
    nw = args.nw if args.nw > 0 else (n // 2 + 1)
    nr = args.nr if args.nr > 0 else (n // 2 + 1)

    if nw < (n // 2 + 1):
        raise ValueError(f"invalid Nw={nw}. must be >= majority ({n // 2 + 1})")
    if nr + nw <= n:
        raise ValueError(f"invalid quorum setup: Nr + Nw must be > N (got Nr={nr}, Nw={nw}, N={n})")

    server = ReplicaServer(
        host=args.host,
        port=args.port,
        node_id=args.id,
        peers=peers,
        nw=nw,
        nr=nr,
        data_dir=args.data_dir,
    )
    server.run()


if __name__ == "__main__":
    main()
