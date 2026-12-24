"""Exercise the public API while a second tenant continuously edits a record."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Event
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://127.0.0.1:" + os.getenv("PORT", "8082")
TOKENS = {t: os.getenv("TENANT_" + t + "_TOKEN", "local-demo-" + t.lower()) for t in ("A", "B")}


def api(tenant, path, method="GET", body=None):
    req = Request(BASE + path, method=method, data=None if body is None else json.dumps(body).encode(),
                  headers={"Authorization":"Bearer " + TOKENS[tenant], "Content-Type":"application/json"})
    with urlopen(req, timeout=10) as res:
        raw = res.read()
        return json.loads(raw) if raw else None


def rejected(code, *args):
    try:
        api(*args)
    except HTTPError as exc:
        assert exc.code == code, exc
        return
    raise AssertionError("Unexpected success")


def demo():
    suffix = uuid4().hex[:10]
    def create(tenant, kind, key, content, parent=None):
        return api(tenant, "/items", "PUT", dict(id=key+suffix, kind=kind, content=content, parent=parent, version=0))

    children = []
    stop = Event()
    with tempfile.TemporaryFile(mode="w+") as log, ThreadPoolExecutor(1) as pool:
        def launch(*args):
            proc = subprocess.Popen(["java","-jar",str(ROOT / "target/single-tenant-restore-1.0.0.jar"),*args],
                                    stdout=log,stderr=log)
            children.append(proc)
            return proc
        try:
            server = launch("--worker.enabled=false")
            for _ in range(200):
                if server.poll() is not None:
                    raise RuntimeError("API exited during startup")
                try:
                    api("A","/snapshot")
                    break
                except URLError:
                    time.sleep(0.15)
            project = create("A","project","p","Field trial")
            task = create("A","task","t","Photograph inventory",project["id"])
            comment = create("A","comment","c","Bring camera",task["id"])
            omit = create("A","comment","x","Optional note",task["id"])
            newer = create("A","project","n","Old name")
            snapshot = api("A","/snapshot")
            if cli := os.getenv("SNAPSHOT_CLI"):
                exported = subprocess.check_output([cli,"export","A",BASE],env=dict(os.environ,TENANT_TOKEN=TOKENS["A"]))
                assert json.loads(exported) == snapshot
                with tempfile.NamedTemporaryFile(suffix=".json") as backup:
                    backup.write(exported)
                    backup.flush()
                    subprocess.run([cli,"validate","A",backup.name],check=True)
            b = create("B","project","p","Initial value")
            baseline = {i["id"]:i for i in api("B","/snapshot")["items"]}
            def writer():
                current = b
                writes = 0
                while not stop.is_set():
                    writes += 1
                    current = api("B","/items","PUT",dict(current,content=f"B edit {writes}"))
                    stop.wait(0.04)
                return current, writes
            future = pool.submit(writer)
            api("A",f"/items/{project['id']}?version={project['version']}","DELETE")
            newer = api("A","/items","PUT",dict(newer,content="Renamed after snapshot"))
            rejected(403,"B","/restores","POST",snapshot)
            rejected(400,"A","/restores","POST",dict(snapshot,items=[task]))
            job = api("A","/restores","POST",snapshot)
            second_job = api("A","/restores","POST",snapshot)
            path = "/restores/" + job["id"]
            rejected(404,"B",path)
            diffs = {d["id"]:d["decision"] for d in job["diff"]}
            assert diffs[newer["id"]] == "CONFLICT"
            assert diffs[task["id"]] == "RESTORE"
            rejected(409,"A",path+"/apply","POST",{"ids":[comment["id"]]})
            selected = {"ids":[comment["id"],task["id"],project["id"]]}
            api("A",path+"/apply","POST",selected)
            args = ("--spring.main.web-application-type=none","--worker.enabled=true")
            broken = launch(*args,"--worker.crash-before-commit=true")
            assert broken.wait(45) == 74
            assert api("A",path)["state"] == "QUEUED"
            assert project["id"] not in {i["id"] for i in api("A","/snapshot")["items"]}
            launch(*args)
            for _ in range(300):
                result = api("A",path)
                if result["state"].startswith("DONE"):
                    break
                time.sleep(0.1)
            assert result["state"] == "DONE"
            assert api("A",path+"/apply","POST",selected)["state"] == "DONE"
            actual = {i["id"]:i for i in api("A","/snapshot")["items"]}
            assert actual[newer["id"]] == newer and omit["id"] not in actual
            for row in (project, task, comment):
                assert all(actual[row["id"]][k] == row[k] for k in ("kind","parent","content"))
            # Apply another plan captured before restoration. Its old revision must fail.
            edited = api("A","/items","PUT",dict(actual[project["id"]],content="Edited after dry run"))
            stale_path = "/restores/" + second_job["id"]
            api("A",stale_path+"/apply","POST",{"ids":[project["id"]]})
            for _ in range(100):
                late = api("A",stale_path)
                if late["state"] == "DONE_WITH_CONFLICTS":
                    break
                time.sleep(.1)
            assert any(row["outcome"] == "VERSION_CONFLICT" for row in late["diff"])
            assert edited in api("A","/snapshot")["items"]
            stop.set()
            latest, writes = future.result()
            baseline[b["id"]] = latest
            assert {i["id"]:i for i in api("B","/snapshot")["items"]} == baseline and writes > 1
            print(json.dumps(dict(restored=3, unselected=1, newer_edit="CONFLICT", interrupted_job="recovered",
                                  tenant_b_writes=writes, unexpected_tenant_b_changes=0),indent=2))
        except BaseException:
            log.seek(0)
            print(log.read()[-8000:])
            raise
        finally:
            stop.set()
            for proc in reversed(children):
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(15)


if __name__ == "__main__":
    demo()
