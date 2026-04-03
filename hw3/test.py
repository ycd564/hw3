import os
import shutil
import subprocess
import sys
import time
from typing import Any, Callable, Dict, Optional

import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
NODE_PORTS = {1: 5001, 2: 5002, 3: 5003}
PEERS = "1=127.0.0.1:5001,2=127.0.0.1:5002,3=127.0.0.1:5003"
TIMEOUT = 2.5


def req_get(port: int, path: str, params: Optional[dict] = None) -> requests.Response:
    return requests.get(f"http://127.0.0.1:{port}{path}", params=params, timeout=TIMEOUT)


def req_post(port: int, path: str, payload: dict) -> requests.Response:
    return requests.post(f"http://127.0.0.1:{port}{path}", json=payload, timeout=TIMEOUT)


def wait_until(condition: Callable[[], bool], timeout: float, interval: float = 0.2) -> bool:
    start = time.time()
    while time.time() - start < timeout:
        if condition():
            return True
        time.sleep(interval)
    return False


class Cluster:
    def __init__(self, name: str):
        self.name = name
        self.processes: Dict[int, subprocess.Popen] = {}
        self.log_files: Dict[int, any] = {}
        self.data_dir = os.path.join(BASE_DIR, "data", name)
        self.log_dir = os.path.join(BASE_DIR, "logs", name)

        shutil.rmtree(self.data_dir, ignore_errors=True)
        shutil.rmtree(self.log_dir, ignore_errors=True)
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.log_dir, exist_ok=True)

    def start_node(self, node_id: int) -> None:
        if node_id in self.processes:
            return
        port = NODE_PORTS[node_id]
        log_path = os.path.join(self.log_dir, f"server_{port}.log")
        f = open(log_path, "a", encoding="utf-8")
        cmd = [
            sys.executable,
            "server.py",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--id",
            str(node_id),
            "--peers",
            PEERS,
            "--nw",
            "2",
            "--nr",
            "2",
            "--data-dir",
            self.data_dir,
        ]
        p = subprocess.Popen(
            cmd,
            cwd=BASE_DIR,
            stdout=f,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self.processes[node_id] = p
        self.log_files[node_id] = f

        ok = wait_until(lambda: self._is_healthy(node_id), timeout=10)
        if not ok:
            raise RuntimeError(f"node {node_id} failed to start")

    def stop_node(self, node_id: int) -> None:
        p = self.processes.get(node_id)
        if p is None:
            return

        try:
            p.terminate()
            p.wait(timeout=5)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass

        self.processes.pop(node_id, None)
        f = self.log_files.pop(node_id, None)
        if f:
            f.close()

    def start_all(self) -> None:
        for node_id in sorted(NODE_PORTS.keys()):
            self.start_node(node_id)

    def stop_all(self) -> None:
        for node_id in list(self.processes.keys()):
            self.stop_node(node_id)

    def _is_healthy(self, node_id: int) -> bool:
        port = NODE_PORTS[node_id]
        try:
            r = req_get(port, "/health")
            return r.status_code == 200
        except Exception:
            return False

    def status(self, node_id: int) -> Optional[dict]:
        port = NODE_PORTS[node_id]
        try:
            r = req_get(port, "/status")
            if r.status_code != 200:
                return None
            return r.json()
        except Exception:
            return None

    def state(self, node_id: int) -> Optional[dict]:
        port = NODE_PORTS[node_id]
        try:
            r = req_get(port, "/state")
            if r.status_code != 200:
                return None
            return r.json()
        except Exception:
            return None

    def add_update(self, node_id: int, key: str, value: str) -> requests.Response:
        return req_post(NODE_PORTS[node_id], "/add_update", {"key": key, "value": value})

    def read(self, node_id: int, key: str) -> requests.Response:
        return req_get(NODE_PORTS[node_id], "/read", params={"key": key})

    def key_record(self, node_id: int, key: str) -> Dict[str, Any]:
        state = self.state(node_id) or {}
        return state.get("store", {}).get(key, {})

    def wait_for_stable_leader(self, timeout: float = 15.0) -> int:
        def stable() -> Optional[int]:
            leaders = []
            for node_id in self.processes.keys():
                s = self.status(node_id)
                if not s:
                    return None
                if s.get("leader_id") is None:
                    return None
                leaders.append(int(s["leader_id"]))
            if len(set(leaders)) == 1:
                chosen = leaders[0]
                if chosen in self.processes:
                    return chosen
                return None
            return None

        leader_holder = {"id": None}

        def cond() -> bool:
            leader = stable()
            if leader is not None:
                leader_holder["id"] = leader
                return True
            return False

        ok = wait_until(cond, timeout=timeout)
        if not ok:
            raise RuntimeError("leader did not stabilize in time")
        return int(leader_holder["id"])


def test_case_1_quorum_commit() -> None:
    print("\n=== Test Case 1: commit happens only after write quorum ===")
    cluster = Cluster("test1")
    try:
        cluster.start_all()
        leader = cluster.wait_for_stable_leader()
        print(f"Leader elected: node {leader}")

        print("Step 0: send add_update to a non-leader and verify forwarding to leader")
        non_leader = 1 if leader != 1 else 2
        forwarded = cluster.add_update(non_leader, "fwd_key", "fwd_value")
        print("Forwarded write response:", forwarded.status_code, forwarded.json())
        assert forwarded.status_code == 200 and forwarded.json().get("ok") is True
        assert cluster.read(leader, "fwd_key").json().get("value") == "fwd_value"

        print("Step 1: stop node 3, keep 2 replicas alive -> quorum should still be possible")
        cluster.stop_node(3)
        leader_after_stop = cluster.wait_for_stable_leader(timeout=12)
        print(f"Leader after node3 stop: node {leader_after_stop}")

        resp = cluster.add_update(leader_after_stop, "k1", "v1")
        print("Write with 2 live replicas status:", resp.status_code, resp.json())
        assert resp.status_code == 200 and resp.json().get("ok") is True

        read_1 = cluster.read(1, "k1").json()
        read_2 = cluster.read(2, "k1").json()
        print("Read from node1:", read_1)
        print("Read from node2:", read_2)
        assert read_1.get("value") == "v1"
        assert read_2.get("value") == "v1"

        print("Step 2: stop node 2, only 1 replica alive -> quorum should fail")
        cluster.stop_node(2)
        leader_after_second_stop = cluster.wait_for_stable_leader(timeout=12)
        print(f"Leader after node2 stop: node {leader_after_second_stop}")

        resp_fail = cluster.add_update(1, "k_no_quorum", "should_not_commit")
        print("Write with only 1 live replica status:", resp_fail.status_code, resp_fail.json())
        assert resp_fail.status_code >= 500

        state_1 = cluster.state(1)
        assert state_1 is not None
        assert "k_no_quorum" not in state_1.get("store", {})
        print("PASS: write was rejected and state was not committed without quorum")
    finally:
        cluster.stop_all()


def test_case_2_read_quorum() -> None:
    print("\n=== Test Case 2: read works with quorum and resolves disagreement ===")
    cluster = Cluster("test2")
    try:
        cluster.start_all()
        leader = cluster.wait_for_stable_leader()
        print(f"Leader elected: node {leader}")

        r1 = cluster.add_update(1, "rkey", "v1")
        print("Initial write:", r1.status_code, r1.json())
        assert r1.status_code == 200 and r1.json().get("ok") is True

        print("Stop node 3 to make it stale")
        cluster.stop_node(3)
        leader_after_stop = cluster.wait_for_stable_leader(timeout=12)
        print(f"Leader after node3 stop: node {leader_after_stop}")

        r2 = cluster.add_update(leader_after_stop, "rkey", "v2")
        print("Write while node3 is down:", r2.status_code, r2.json())
        assert r2.status_code == 200 and r2.json().get("ok") is True

        print("Restart node 3 (it must restore and read latest value)")
        cluster.start_node(3)
        cluster.wait_for_stable_leader()
        time.sleep(1.5)

        read_from_3 = cluster.read(3, "rkey")
        print("Read from restarted node3:", read_from_3.status_code, read_from_3.json())
        assert read_from_3.status_code == 200
        assert read_from_3.json().get("value") == "v2"
        print("Read attempts used:", read_from_3.json().get("attempts"))

        synced = wait_until(
            lambda: (cluster.state(3) or {}).get("store", {}).get("rkey", {}).get("value") == "v2",
            timeout=8,
        )
        assert synced, "node3 did not converge to v2"
        print("PASS: read quorum returned latest value and stale replica converged")
    finally:
        cluster.stop_all()


def test_case_3() -> None:
    print("\n=== Test Case 3: crash/restart restore to leader state ===")
    cluster = Cluster("test3")
    try:
        cluster.start_all()
        leader = cluster.wait_for_stable_leader()
        print(f"Leader elected: node {leader}")

        w1 = cluster.add_update(1, "p1", "base")
        print("Initial write p1=base:", w1.status_code, w1.json())
        assert w1.status_code == 200 and w1.json().get("ok") is True

        print("Stop node 2, commit an update while it is down")
        cluster.stop_node(2)
        time.sleep(1.0)

        w2 = cluster.add_update(1, "p1", "after_failure")
        print("Write while node2 down:", w2.status_code, w2.json())
        assert w2.status_code == 200 and w2.json().get("ok") is True

        rec1 = cluster.key_record(1, "p1")
        rec3 = cluster.key_record(3, "p1")
        print("Vector clocks while node2 is down:", rec1.get("vector_clock"), rec3.get("vector_clock"))
        assert rec1.get("vector_clock")
        assert rec1.get("vector_clock") == rec3.get("vector_clock")

        print("Restart node 2 and verify restore")
        cluster.start_node(2)
        cluster.wait_for_stable_leader()

        restored_2 = wait_until(
            lambda: (cluster.state(2) or {}).get("store", {}).get("p1", {}).get("value") == "after_failure",
            timeout=10,
        )
        assert restored_2, "node2 did not restore after restart"
        vc_restored_2 = cluster.key_record(2, "p1").get("vector_clock")
        vc_leader = cluster.key_record(cluster.wait_for_stable_leader(), "p1").get("vector_clock")
        print("Vector clock after node2 restore:", vc_restored_2)
        assert vc_restored_2 == vc_leader
        print("Node2 restored to leader state successfully")

        current_leader = cluster.wait_for_stable_leader()
        print(f"Current leader before crash: node {current_leader}")

        print("Crash current leader and force re-election")
        cluster.stop_node(current_leader)

        new_leader = cluster.wait_for_stable_leader(timeout=15)
        print(f"New leader after crash: node {new_leader}")

        w3 = cluster.add_update(new_leader, "p1", "after_leader_crash")
        print("Write after leader crash:", w3.status_code, w3.json())
        assert w3.status_code == 200 and w3.json().get("ok") is True

        print(f"Restart old leader node {current_leader} and verify rollback/sync")
        cluster.start_node(current_leader)
        cluster.wait_for_stable_leader(timeout=20)

        restored_old_leader = wait_until(
            lambda: (cluster.state(current_leader) or {}).get("store", {}).get("p1", {}).get("value")
            == "after_leader_crash",
            timeout=12,
        )
        assert restored_old_leader, "old leader did not restore to current leader state"
        final_leader = cluster.wait_for_stable_leader(timeout=15)
        vc_old = cluster.key_record(current_leader, "p1").get("vector_clock")
        vc_final_leader = cluster.key_record(final_leader, "p1").get("vector_clock")
        print("Vector clocks after old leader restart:", {"old": vc_old, "leader": vc_final_leader})
        assert vc_old == vc_final_leader
        print("PASS: crashed replica restored to current leader state")
    finally:
        cluster.stop_all()


def main() -> None:
    print("Running integration tests with N=3, Nw=2, Nr=2")
    test_case_1_quorum_commit()
    test_case_2_read_quorum()
    test_case_3()
    print("\nAll tests passed.")


if __name__ == "__main__":
    main()
