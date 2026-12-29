"""Run against a disposable database, with API and worker in one JVM."""
import json
import subprocess
import time
from uuid import uuid4
from demo import ROOT, api, rejected, URLError


def wait(path):
    for _ in range(100):
        row = api("A", path)
        if row["state"].startswith("DONE"):
            return row
        time.sleep(.1)
    raise AssertionError("Worker did not finish")


def exercise(mode):
    suffix = uuid4().hex[:10]
    p, t, c = [k + suffix for k in "ptc"]
    def create(tenant, key, kind, parent=None):
        return api(tenant, "/items", "PUT", dict(id=key, content="Original", kind=kind, parent=parent, version=0))
    project = create("A", p, "project")
    create("A", t, "task", p)
    create("A", c, "comment", t)
    create("B", p, "project")
    before = api("B", "/snapshot")
    snap = api("A", "/snapshot")
    api("A", f"/items/{p}?version={project['version']}", "DELETE")
    paths = ["/restores/" + api("A", "/restores", "POST", snap)["id"] for _ in range(2)]
    api("A", paths[0] + "/apply", "POST", {"ids":[p], "mode":"STRICT"})
    assert wait(paths[0])["state"] == "DONE"
    current = next(i for i in api("A","/snapshot")["items"] if i["id"] == p)
    edit = api("A","/items","PUT",dict(current, content="New purpose"))
    path = paths[1] + "/apply"
    body = {"ids":[p,t,c]}
    if mode == "STRICT":
        body["mode"] = mode
    api("A", path, "POST", body)
    job = wait(paths[1])
    assert job["state"] == "DONE_WITH_CONFLICTS" and job["mode"] == mode
    assert api("A", path, "POST", body)["state"] == job["state"]
    rejected(409, "A", path, "POST", dict(body, mode="BEST_EFFORT" if mode=="STRICT" else "STRICT"))
    rows = {r["id"]:r for r in job["diff"]}
    assert rows[p]["outcome"] == "VERSION_CONFLICT"
    assert rows[p]["reviewed_content"] == "Original" and rows[p]["reviewed_deleted"]
    assert rows[p]["current_content"] == "New purpose" and not rows[p]["currently_deleted"]
    assert rows[p]["reviewed_version"] != rows[p]["current_version"] == edit["version"]
    after = api("A", "/snapshot")["items"]
    assert edit in after and api("B", "/snapshot") == before
    for key in (t,c):
        assert rows[key]["outcome"] == ("BLOCKED_ANCESTOR" if mode=="STRICT" else "RESTORED")
        assert rows[key]["blocked_by"] == (p if mode=="STRICT" else None)
        assert any(i["id"]==key for i in after) == (mode != "STRICT")
    return dict(mode=mode, parent=rows[p]["outcome"], task=rows[t]["outcome"],
                comment=rows[c]["outcome"], tenant_b_unchanged=True, replay_mode_locked=True)


def unselected():
    suffix = uuid4().hex[:10]
    p, t, c = [k + suffix for k in "ptc"]
    def item(key, kind, parent=None):
        return api("A", "/items", "PUT", dict(id=key, content="Original", kind=kind, parent=parent, version=0))
    project = item(p, "project")
    item(t, "task", p)
    comment = item(c, "comment", t)
    snapshot = api("A", "/snapshot")
    api("A", f"/items/{c}?version={comment['version']}", "DELETE")
    path = "/restores/" + api("A", "/restores", "POST", snapshot)["id"]
    api("A", "/items", "PUT", dict(project, content="Changed after preview"))
    api("A", path + "/apply", "POST", {"ids":[c], "mode":"STRICT"})
    result = {r["id"]:r for r in wait(path)["diff"]}
    assert result[p]["reviewed_content"] == "Original"
    assert result[p]["current_content"] == "Changed after preview"
    assert result[c]["outcome"] == "BLOCKED_ANCESTOR" and result[c]["blocked_by"] == p
    assert not result[t]["selected"] and not result[p]["selected"]
    return dict(unselected_grandparent_blocked=True, original_preview_preserved=True)


if __name__ == "__main__":
    proc = subprocess.Popen(["java","-jar",str(ROOT/"target/single-tenant-restore-1.0.0.jar"),
                             "--worker.enabled=true"], stdout=subprocess.DEVNULL)
    try:
        for _ in range(160):
            if proc.poll() is not None:
                raise RuntimeError("Application startup failed")
            try:
                api("A","/snapshot")
                break
            except URLError:
                time.sleep(.15)
        print(json.dumps([exercise(mode) for mode in ("BEST_EFFORT", "STRICT")] + [unselected()], indent=2))
    finally:
        proc.terminate()
        proc.wait(15)
