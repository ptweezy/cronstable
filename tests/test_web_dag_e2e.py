"""Test the DAG card and run drawer against a running daemon.

Use ``tests/_web_e2e.py`` with durable storage and DAGs that cover parallel
tasks, XCom values, approval gates, failures, backfill, and streamed task
logs. The daemon executes task commands and stores the run documents that
the dashboard displays. Tests check these behaviors:

* The DAG card lists configured DAGs and sends trigger requests.
* The Runs, Tasks, Graph, XCom, and Logs tabs display run data. The graph
  arranges tasks by dependency rank.
* Approval decisions update the stored run. If another client has already
  decided a gate, the dashboard displays the daemon's 409 response.
* Backfill creates runs. Recovery previews and starts runs, and offers a
  retry when the daemon rejects a stale preview with a 409 response.
* ``#dag/<name>`` and ``#dag/<name>/<run>`` open the corresponding drawer.
"""

import json
import re

import pytest

pytest.importorskip("playwright.sync_api")

from tests import _web_e2e as e2e  # noqa: E402


@pytest.fixture(scope="module")
def browser():
    with e2e.browser_session() as b:
        yield b


def _click(page, selector):
    page.evaluate("(s) => document.querySelector(s).click()", selector)


def _open_dag(page, name):
    page.wait_for_selector('#dagRows tr[data-dag="{}"]'.format(name))
    _click(page, '#dagRows [data-dagopen="{}"]'.format(name))
    page.wait_for_selector('#dagDrawer[aria-hidden="false"]')


def _tab(page, tab):
    _click(page, '#dagTabs button[data-dtab="{}"]'.format(tab))
    page.wait_for_selector(
        '#dagDrawer .dpane.active[data-dpane="{}"]'.format(tab)
    )


def _task_states(page):
    """Return a mapping from task names to state labels in the Tasks tab."""
    return page.evaluate(
        """() => Object.fromEntries(
          [...document.querySelectorAll('#dgTasks tbody tr')].map((tr) => [
            tr.cells[0].querySelector('b').textContent,
            // Read the state label without the preceding icon.
            tr.cells[1].textContent.slice(
              tr.cells[1].querySelector('.g').textContent.length),
          ]))"""
    )


def _wait_task_state(page, task, label):
    page.wait_for_function(
        """([task, label]) => [...document.querySelectorAll(
            '#dgTasks tbody tr')].some((tr) =>
              tr.cells[0].textContent.startsWith(task) &&
              tr.cells[1].textContent.includes(label))""",
        arg=[task, label],
    )


def _posts(page):
    """Each POST the page sent, as its path and the values of its body.

    Every trigger carries a ``requestId`` of its own, which
    :func:`_request_ids` reads. It is left out here, so a trigger that
    chose no values reads as ``None``.
    """
    posts = []
    for r in page.faults.requests:
        if r["method"] != "POST":
            continue
        body = json.loads(r["body"]) if r["body"] else None
        if r["path"].endswith("/trigger"):
            assert re.fullmatch("[0-9a-f]{32}", body.pop("requestId"))
            body = body or None
        posts.append((r["path"], body))
    return posts


def _request_ids(page, path):
    """The ``requestId`` of each trigger the page sent to ``path``."""
    return [
        json.loads(r["body"])["requestId"]
        for r in page.faults.sent("POST", path)
    ]


def _slow_dag():
    code = (
        "import time\n"
        "for i in range(400):\n"
        '    print("tick", i, flush=True)\n'
        "    time.sleep(0.05)"
    )
    return {
        "name": "slowdag",
        "tasks": [
            {
                "id": "ticker",
                "command": e2e.py_cmd(code),
                # Enable output capture so task logs can be streamed.
                "captureStdout": True,
            },
            {"id": "after", "dependsOn": ["ticker"], "command": "echo done"},
        ],
    }


# --------------------------------------------------------------------------
# card, trigger, tabs
# --------------------------------------------------------------------------


def test_card_lists_dags_and_trigger_starts_a_real_run(browser, tmp_path):
    nightly = e2e.diamond_dag("nightly", gate=False)
    nightly["schedule"] = "0 0 1 1 *"
    dags = [e2e.diamond_dag("diamond"), nightly]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(
            browser, daemon.url, prefs={"pollMs": 1000}
        ) as page:
            page.faults.record()
            page.wait_for_selector('#dagRows tr[data-dag="diamond"]')
            assert page.text_content("#dagMeta") == "2 workflows"
            row = '#dagRows tr[data-dag="diamond"]'
            assert page.text_content(row + " .dagname") == "diamond"
            assert page.text_content(row + " .dagmeta") == (
                "5 tasks · 4 · 1 approval"
            )
            assert "no runs" in page.text_content(row)
            assert "manual" in page.text_content(row)
            # the scheduled DAG shows its cron chip with a description
            chip = '#dagRows tr[data-dag="nightly"] .chip'
            assert page.text_content(chip) == "0 0 1 1 *"
            assert page.get_attribute(chip, "title")

            _click(page, '#dagRows [data-dagtrigger="diamond"]')
            assert "ok" in e2e.wait_toast(page, "▶ triggered diamond")
            assert _posts(page) == [("/dags/diamond/trigger", None)]
            page.wait_for_selector(row + " .rpill.running")
            page.wait_for_function(
                "(sel) => document.querySelector(sel).textContent"
                ".includes('1 run')",
                arg=row,
            )
            # the card toggle hides it and the choice persists
            _click(page, "#dagsBtn")
            page.wait_for_function(
                "document.getElementById('dagCard').style.display === 'none'"
            )
            page.reload()
            page.wait_for_selector("#rows tr[data-job]")
            page.wait_for_function(
                "document.getElementById('dagsBtn').style.display === ''"
            )
            assert not page.is_visible("#dagCard")
            _click(page, "#dagsBtn")
            page.wait_for_selector(row + " .rpill.running")
        runs = daemon.api("GET", "/dags/diamond/runs")[1]["runs"]
        assert len(runs) == 1 and runs[0]["kind"] == "manual"


def test_drawer_tabs_render_a_real_run(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        run_key = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", run_key)
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "diamond")
            # Runs: the one run, selected, with its state and kind
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            assert (
                page.get_attribute("#dgRuns tr.dagrun", "data-runkey")
                == run_key
            )
            assert page.text_content("#dgRuns .rpill").endswith("running")
            assert page.text_content("#dgRuns .kbadge") == "manual"
            assert page.evaluate("location.hash") == (
                "#dag/diamond/" + run_key
            )
            page.wait_for_function(
                "document.getElementById('dgState').textContent"
                ".includes('running')"
            )
            meta = page.inner_text("#dgMeta")
            assert "5 tasks" in meta and "manual" in meta
            assert run_key[:20] in meta

            _tab(page, "tasks")
            _wait_task_state(page, "gate", "running")
            assert _task_states(page) == {
                "extract": "success",
                "left": "success",
                "right": "success",
                "gate": "running",
                "publish": "pending",
            }
            assert (
                page.text_content("#dgTasks tbody tr:nth-child(4) .kbadge")
                == "approval"
            )
            assert "awaiting approval" in page.inner_text("#dgTasks")
            assert (
                page.inner_text("#dgTasks tbody tr:nth-child(1) .exit") == "0"
            )

            _tab(page, "xcom")
            page.wait_for_selector("#dgXcom .xcomval")
            cells = page.evaluate(
                "[...document.querySelectorAll('#dgXcom tbody td')]"
                ".map((td) => td.textContent)"
            )
            assert cells == ["extract", "rows", "10 B", '["a","b"]\n']

            # Logs: a finished task has no live buffer to tail
            _tab(page, "logs")
            options = page.evaluate(
                "[...document.querySelectorAll('#dgLogTask option')]"
                ".map((o) => o.textContent)"
            )
            assert options == [
                "— pick a task —",
                "extract · success",
                "gate · running",
                "left · success",
                "publish · pending",
                "right · success",
            ]
            page.select_option("#dgLogTask", "extract")
            page.wait_for_function(
                "document.getElementById('dgLogNote').textContent === "
                "'no live output (task is not running)'"
            )


def test_graph_lays_out_the_diamond_by_rank(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        run_key = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", run_key)
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "diamond")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "graph")
            page.wait_for_selector("#dgGraph svg g.node")
            nodes = page.evaluate(
                """() => Object.fromEntries(
                  [...document.querySelectorAll('#dgGraph g.node')].map(
                    (g) => { const r = g.querySelector('rect'); return [
                      g.getAttribute('data-gtask'),
                      { x: +r.getAttribute('x'), y: +r.getAttribute('y'),
                        w: +r.getAttribute('width'),
                        title: g.querySelector('title').textContent,
                        text: g.querySelector('text').textContent }]; }))"""
            )
            assert sorted(nodes) == [
                "extract",
                "gate",
                "left",
                "publish",
                "right",
            ]
            # one column per dependency rank, left to right
            assert nodes["extract"]["x"] < nodes["left"]["x"]
            assert nodes["left"]["x"] == nodes["right"]["x"]
            assert nodes["left"]["y"] != nodes["right"]["y"]
            assert nodes["left"]["x"] < nodes["gate"]["x"]
            assert nodes["gate"]["x"] < nodes["publish"]["x"]
            # no two nodes overlap
            boxes = [(n["x"], n["y"]) for n in nodes.values()]
            assert len(set(boxes)) == 5
            # titles carry the live state and the task type
            assert nodes["extract"]["title"] == "extract · success"
            assert nodes["gate"]["title"] == "gate · running (approval)"
            assert nodes["publish"]["title"] == "publish · pending"
            assert nodes["gate"]["text"].endswith("gate")

            edges = page.evaluate(
                "[...document.querySelectorAll('#dgGraph path.edge')]"
                ".map((p) => p.getAttribute('d'))"
            )
            assert len(edges) == 5
            # each edge leaves a node's right side and enters one's left
            ends = set()
            for d in edges:
                nums = [
                    float(v)
                    for v in d.replace("M", "").replace("C", "").split()
                ]
                ends.add(((nums[0], nums[1]), (nums[-2], nums[-1])))
            rights = {
                (n["x"] + n["w"], n["y"] + 15): k for k, n in nodes.items()
            }
            lefts = {(n["x"], n["y"] + 15): k for k, n in nodes.items()}
            assert sorted((rights[a], lefts[b]) for a, b in ends) == [
                ("extract", "left"),
                ("extract", "right"),
                ("gate", "publish"),
                ("left", "gate"),
                ("right", "gate"),
            ]
            # The SVG is large enough to contain every node.
            size = page.evaluate(
                "(() => { const s = document.querySelector('#dgGraph svg');"
                " return [+s.getAttribute('width'), "
                "+s.getAttribute('height')]; })()"
            )
            assert size[0] > nodes["publish"]["x"] + nodes["publish"]["w"]
            assert size[1] > max(n["y"] for n in nodes.values()) + 30
            # Clicking a graph node opens the Tasks tab.
            page.click('#dgGraph g.node[data-gtask="gate"]')
            page.wait_for_selector(
                '#dagDrawer .dpane.active[data-dpane="tasks"]'
            )


def test_task_log_tail_streams_a_running_task(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[_slow_dag()]) as daemon:
        run_key = daemon.trigger_dag("slowdag")
        daemon.wait_dag(
            "slowdag",
            run_key,
            lambda run: run["tasks"]["ticker"]["state"] == "running",
        )
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "slowdag")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "logs")
            page.wait_for_selector(
                '#dgLogTask option[value="ticker"]', state="attached"
            )
            page.select_option("#dgLogTask", "ticker")
            page.wait_for_function(
                "document.querySelectorAll('#dgTerm .ln.stdout').length > 5"
            )
            first = page.evaluate(
                "document.querySelectorAll('#dgTerm .ln').length"
            )
            page.wait_for_function(
                "(n) => document.querySelectorAll('#dgTerm .ln').length "
                "> n + 5",
                arg=first,
            )
            assert page.text_content("#dgTerm .ln") == "tick 0"
            path = "/dags/slowdag/runs/{}/tasks/ticker/logs".format(run_key)
            assert len(page.faults.sent("GET", path)) == 1
            # Polling updates the other tabs without closing the log stream.
            page.wait_for_function(
                "(n) => document.querySelectorAll('#dgTerm .ln').length "
                "> n + 40",
                arg=first,
            )
            assert len(page.faults.sent("GET", path)) == 1
            # leaving the tab drops the stream; returning opens a new one
            _tab(page, "tasks")
            _wait_task_state(page, "ticker", "running")
            _tab(page, "logs")
            e2e.wait_until(
                lambda: len(page.faults.sent("GET", path)) == 2, page
            )
            page.wait_for_function(
                "document.querySelectorAll('#dgTerm .ln.stdout').length > 5"
            )
            # the replay starts from the task's first line again
            assert page.text_content("#dgTerm .ln") == "tick 0"
            # Selecting "pick a task" stops the log stream.
            page.select_option("#dgLogTask", "")
            count = page.evaluate(
                "document.querySelectorAll('#dgTerm .ln').length"
            )
            page.wait_for_function(
                "(t0) => performance.now() - t0 > 400",
                arg=page.evaluate("performance.now()"),
            )
            assert (
                page.evaluate(
                    "document.querySelectorAll('#dgTerm .ln').length"
                )
                == count
            )


# --------------------------------------------------------------------------
# approval gate
# --------------------------------------------------------------------------


def test_approve_through_the_page_completes_the_run(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        run_key = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", run_key)
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "diamond")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            page.click('#dgTasks [data-approve="gate"]')
            assert "ok" in e2e.wait_toast(page, "✓ approved gate")
            path = "/dags/diamond/runs/{}/tasks/gate/decision".format(run_key)
            assert _posts(page) == [
                (path, {"decision": "approve", "by": "dashboard"})
            ]
            sent = page.faults.sent("POST", path)[0]
            assert sent["headers"]["content-type"] == "application/json"
            # The drawer polls until the run completes.
            _wait_task_state(page, "publish", "success")
            page.wait_for_function(
                "document.getElementById('dgState').textContent"
                ".includes('success')"
            )
            assert "approved by dashboard" in page.inner_text("#dgTasks")
            assert not page.query_selector("#dgTasks [data-approve]")
            page.wait_for_selector(
                '#dagRows tr[data-dag="diamond"] .rpill.success'
            )
        run = daemon.dag_run("diamond", run_key)
        assert run["state"] == "success"
        assert run["tasks"]["gate"]["approval"]["decision"] == "approved"
        assert run["tasks"]["gate"]["approval"]["by"] == "dashboard"


def test_reject_through_the_page_fails_the_run(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        run_key = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", run_key)
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "diamond")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            page.click('#dgTasks [data-reject="gate"]')
            assert "ok" in e2e.wait_toast(page, "✕ rejected gate")
            assert _posts(page)[0][1] == {
                "decision": "reject",
                "by": "dashboard",
            }
            _wait_task_state(page, "gate", "failed")
            _wait_task_state(page, "publish", "dependency failed")
            assert "rejected by dashboard" in page.inner_text("#dgTasks")
            page.wait_for_function(
                "document.getElementById('dgState').textContent"
                ".includes('failed')"
            )
            # a failed run enables recovery
            page.wait_for_function(
                "!document.getElementById('dgRecoverBtn').disabled"
            )
        run = daemon.dag_run("diamond", run_key)
        assert run["state"] == "failed"
        assert run["tasks"]["gate"]["approval"]["decision"] == "rejected"


def test_decision_on_a_gate_decided_elsewhere_shows_the_409(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        run_key = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", run_key)
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "diamond")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            page.wait_for_selector('#dgTasks [data-approve="gate"]')
            # Stop drawer updates, then submit a decision from another client.
            parked = page.faults.hang(
                r"/dags/diamond/runs/[^/]+", method="GET"
            )
            status, _ = daemon.api(
                "POST",
                "/dags/diamond/runs/{}/tasks/gate/decision".format(run_key),
                body={"decision": "approve", "by": "someone-else"},
            )
            assert status == 200
            daemon.wait_dag_state("diamond", run_key, "success")
            page.click('#dgTasks [data-approve="gate"]')
            assert "err" in e2e.wait_toast(
                page, "no longer waiting for approval"
            )
            page.faults.clear(r"/dags/diamond/runs/[^/]+")
            for route in parked:
                route.fallback()
            _click(page, '#dagTabs button[data-dtab="runs"]')
            _tab(page, "tasks")
            page.wait_for_function(
                "document.getElementById('dgTasks').textContent"
                ".includes('approved by someone-else')"
            )


@pytest.mark.parametrize(
    "fault,toast",
    [("500", "decision failed (HTTP 500)"), ("abort", "decision failed")],
)
def test_decision_failures_are_reported(browser, tmp_path, fault, toast):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        run_key = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", run_key)
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "diamond")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            path = r"/dags/diamond/runs/[^/]+/tasks/gate/decision"
            if fault == "abort":
                page.faults.abort(path)
            else:
                page.faults.status(path, 500)
            page.click('#dgTasks [data-approve="gate"]')
            assert "err" in e2e.wait_toast(page, toast)
        run = daemon.dag_run("diamond", run_key)
        assert run["tasks"]["gate"]["awaitingApproval"]


# --------------------------------------------------------------------------
# trigger from the drawer, backfill
# --------------------------------------------------------------------------


def test_trigger_from_the_drawer_selects_the_new_run(browser, tmp_path):
    dags = [e2e.diamond_dag("plain", gate=False)]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "plain")
            page.wait_for_function(
                "document.getElementById('dgRuns').textContent"
                ".includes('No runs yet')"
            )
            assert page.evaluate("location.hash") == "#dag/plain"
            page.click("#dgTrigger")
            e2e.wait_toast(page, "triggered plain")
            # the new run is selected and the view moves to its tasks
            page.wait_for_selector(
                '#dagDrawer .dpane.active[data-dpane="tasks"]'
            )
            _wait_task_state(page, "publish", "success")
            run_key = daemon.api("GET", "/dags/plain/runs")[1]["runs"][0][
                "runKey"
            ]
            assert page.evaluate("location.hash") == ("#dag/plain/" + run_key)
            # The Runs tab lists both runs, newest first.
            page.click("#dgTrigger")
            page.wait_for_function(
                "document.querySelectorAll('#dgRuns tr.dagrun').length === 2"
            )
            _tab(page, "runs")
            newest = page.get_attribute("#dgRuns tr.dagrun", "data-runkey")
            assert newest != run_key
            # selecting the older run switches the detail to it
            page.click('#dgRuns tr[data-runkey="{}"]'.format(run_key))
            page.wait_for_function(
                "(h) => location.hash === h", arg="#dag/plain/" + run_key
            )


def test_trigger_failures_are_reported(browser, tmp_path):
    dags = [e2e.diamond_dag("plain", gate=False)]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.wait_for_selector('#dagRows [data-dagtrigger="plain"]')
            for code, toast in (
                (404, "no such dag"),
                (500, "trigger failed (HTTP 500)"),
            ):
                page.faults.status(r"/dags/plain/trigger", code)
                _click(page, '#dagRows [data-dagtrigger="plain"]')
                assert "err" in e2e.wait_toast(page, toast)
                page.faults.clear(r"/dags/plain/trigger")
            page.faults.abort(r"/dags/plain/trigger")
            _click(page, '#dagRows [data-dagtrigger="plain"]')
            assert "warn" in e2e.wait_toast(
                page,
                "trigger got no answer; trigger plain again with the same "
                "values within 10 minutes, and the run starts only once",
            )
        assert daemon.api("GET", "/dags/plain/runs")[1]["runs"] == []


def test_a_trigger_sent_again_after_no_answer_starts_one_run(
    browser, tmp_path
):
    path = "/dags/plain/trigger"
    button = '#dagRows [data-dagtrigger="plain"]'
    dags = [e2e.diamond_dag("plain", gate=False)]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            page.wait_for_selector(button)
            # the answer to the first trigger never reaches the page
            page.faults.abort(path, times=1)
            _click(page, button)
            assert "warn" in e2e.wait_toast(page, "trigger got no answer")
            (lost,) = _request_ids(page, path)
            # the daemon had the request, and created its run
            first = daemon.api("POST", path, body={"requestId": lost})[1]
            assert first["created"] is True
            # the same trigger again carries the same ID and gets that run
            _click(page, button)
            assert "info" in e2e.wait_toast(
                page,
                "plain run {} was already started by this trigger".format(
                    first["runKey"]
                ),
            )
            assert _request_ids(page, path) == [lost, lost]
            assert len(daemon.api("GET", "/dags/plain/runs")[1]["runs"]) == 1
            # the daemon answered, so the next trigger is a new request
            _click(page, button)
            assert "ok" in e2e.wait_toast(page, "▶ triggered plain")
            assert _request_ids(page, path)[-1] != lost
        assert len(daemon.api("GET", "/dags/plain/runs")[1]["runs"]) == 2


def test_an_unanswered_trigger_is_a_new_request_ten_minutes_later(
    browser, tmp_path
):
    path = "/dags/plain/trigger"
    button = '#dagRows [data-dagtrigger="plain"]'
    dags = [e2e.diamond_dag("plain", gate=False)]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(
            browser,
            daemon.url,
            before_goto=lambda page: page.clock.install(),
        ) as page:
            page.faults.record()
            page.wait_for_selector(button)
            page.faults.abort(path, times=3)
            _click(page, button)
            assert "warn" in e2e.wait_toast(page, "trigger got no answer")
            # each send inside the ten minutes keeps the ID and starts the
            # ten minutes again
            for sent in (2, 3):
                page.clock.fast_forward(9 * 60 * 1000)
                _click(page, button)
                e2e.wait_until(
                    lambda sent=sent: len(_request_ids(page, path)) == sent,
                    page,
                )
            (lost,) = set(_request_ids(page, path))
            # the daemon had the request, and created its run
            assert daemon.api("POST", path, body={"requestId": lost})[1][
                "created"
            ]
            # past the ten minutes, the same trigger starts a run of its own
            page.clock.fast_forward(11 * 60 * 1000)
            _click(page, button)
            assert "ok" in e2e.wait_toast(page, "▶ triggered plain")
            assert _request_ids(page, path)[-1] != lost
        assert len(daemon.api("GET", "/dags/plain/runs")[1]["runs"]) == 2


def _with_fleet_warnings(warnings):
    """A ``GET /dags`` rewrite that lists ``warnings`` on every workflow."""

    def rewrite(dags):
        for entry in dags:
            entry["fleetWarnings"] = warnings
        return dags

    return rewrite


_NODE_A = (
    "host node-a runs a build at run engine level 1 and this workflow needs "
    "level 2; upgrade cronstable on that host"
)


def test_the_card_and_the_drawer_show_fleet_warnings(browser, tmp_path):
    # the daemon lists a live host below the level a workflow needs; a
    # host name comes from the shared store, so the page shows it as text
    hostile = (
        'host x"\'><img src=x data-xss=1 onerror="window.__xss=1"> runs a '
        "build at run engine level 1"
    )
    dags = [e2e.diamond_dag("plain", gate=False)]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            row = '#dagRows tr[data-dag="plain"]'
            page.wait_for_selector(row)
            assert page.query_selector(row + " .ha-chip.fleet") is None
            page.faults.rewrite(
                r"/dags", _with_fleet_warnings([_NODE_A, hostile])
            )
            # the next poll brings the warnings
            chip = row + " .ha-chip.fleet"
            page.wait_for_selector(chip)
            assert page.inner_text(chip) == "⚠ 2 hosts need an upgrade"
            assert page.get_attribute(chip, "title") == (
                _NODE_A + "\n" + hostile
            )
            # the drawer lists every line in full
            _open_dag(page, "plain")
            page.wait_for_function(
                "document.getElementById('dgFleet').style.display !== 'none'"
            )
            assert page.evaluate(
                "[...document.querySelectorAll('#dgFleet span')]"
                ".map((s) => s.textContent)"
            ) == ["⚠ " + _NODE_A, "⚠ " + hostile]
            assert page.evaluate("window.__xss") is None
            assert page.query_selector("[data-xss]") is None
            # one host reads in the singular, and no host clears both
            page.faults.clear(r"/dags")
            page.faults.rewrite(r"/dags", _with_fleet_warnings([_NODE_A]))
            page.wait_for_function(
                "(s) => document.querySelector(s).textContent === "
                "'⚠ 1 host needs an upgrade'",
                arg=chip,
            )
            page.faults.clear(r"/dags")
            page.wait_for_function(
                "(s) => !document.querySelector(s)", arg=chip
            )
            assert not page.is_visible("#dgFleet")


def test_backfill_creates_real_runs(browser, tmp_path):
    nightly = e2e.diamond_dag("nightly", gate=False)
    nightly["schedule"] = "0 0 1 1 *"
    with e2e.Daemon(tmp_path, dags=[nightly]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "nightly")
            assert not page.is_visible("#dgBackfill")
            page.click("#dgBackfillBtn")
            page.wait_for_function("document.activeElement.id === 'dgBfFrom'")
            # a scheduled DAG can backfill or preview failed dates
            assert page.is_enabled("#dgBfFailed")
            assert page.inner_text("#dgBfGo") == "run backfill"
            page.click("#dgBfGo")
            assert "err" in e2e.wait_toast(
                page, "from and to ISO dates are required"
            )
            page.fill("#dgBfFrom", "bogus")
            page.fill("#dgBfTo", "2026-01-02")
            page.click("#dgBfGo")
            assert "err" in e2e.wait_toast(page, "backfill: bad date range")
            assert page.is_visible("#dgBackfill")
            page.fill("#dgBfFrom", "2025-12-30")
            page.click("#dgBfGo")
            assert "ok" in e2e.wait_toast(page, "▦ backfill queued (1 run)")
            assert _posts(page)[-1] == (
                "/dags/nightly/backfill",
                {"from": "2025-12-30", "to": "2026-01-02"},
            )
            page.wait_for_function(
                "document.getElementById('dgBackfill').style.display === "
                "'none'"
            )
            page.wait_for_selector("#dgRuns tr.dagrun")
            assert page.text_content("#dgRuns .kbadge") == "backfill"
            assert "2026-01-01 00:00:00" in page.inner_text("#dgRuns")
        runs = daemon.api("GET", "/dags/nightly/runs")[1]["runs"]
        assert [r["kind"] for r in runs] == ["backfill"]


# --------------------------------------------------------------------------
# recovery
# --------------------------------------------------------------------------


def _failed_daemon(tmp_path):
    daemon = e2e.Daemon(
        tmp_path, dags=[e2e.diamond_dag("broken", gate=False, fail=True)]
    )
    daemon.start()
    run_key = daemon.trigger_dag("broken")
    daemon.wait_dag_state("broken", run_key, "failed")
    return daemon, run_key


def test_recovery_preview_and_start(browser, tmp_path):
    daemon, run_key = _failed_daemon(tmp_path)
    try:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "broken")
            page.wait_for_selector("#dgRuns tr.dagrun .rpill.failed")
            _tab(page, "tasks")
            _wait_task_state(page, "right", "failed")
            assert _task_states(page)["publish"] == "dependency failed"
            assert "command exited with code 1" in page.inner_text("#dgTasks")
            # a manual DAG offers failed-date recovery only
            page.click("#dgBackfillBtn")
            assert page.is_checked("#dgBfFailed")
            assert page.is_disabled("#dgBfFailed")
            assert page.inner_text("#dgBfGo") == "Preview failed dates"
            page.click("#dgBackfillBtn")

            page.wait_for_function(
                "!document.getElementById('dgRecoverBtn').disabled"
            )
            page.click("#dgRecoverBtn")
            page.wait_for_selector("#dgRecoveryGo")
            text = page.inner_text("#dgRecovery")
            assert "2 tasks will run; 2 task results will be reused" in text
            assert "across 1 run." in text
            page.click("#dgRecovery summary")
            detail = page.inner_text("#dgRecovery details")
            assert "Run: publish, right" in detail
            assert "Reuse: extract, left" in detail
            assert "Artifacts: extract/rows" in detail
            recover = "/dags/broken/runs/{}/recover".format(run_key)
            assert _posts(page) == [
                (recover, {"mode": "failed", "dryRun": True})
            ]
            # Dismiss the preview, then preview recovery from one task.
            page.click("#dgRecoveryDismiss")
            assert not page.is_visible("#dgRecovery")
            page.click('#dgTasks [data-recover-task="left"]')
            page.wait_for_selector("#dgRecoveryGo")
            assert _posts(page)[-1] == (
                recover,
                {"mode": "from", "tasks": ["left"], "dryRun": True},
            )
            page.click("#dgRecoveryDismiss")

            page.click("#dgRecoverBtn")
            page.wait_for_selector("#dgRecoveryGo")
            page.click("#dgRecoveryGo")
            assert "ok" in e2e.wait_toast(page, "Recovery started · 1 run")
            body = _posts(page)[-1][1]
            assert body["dryRun"] is False
            assert len(body["planToken"]) == 64
            assert body["allowConfigChange"] is False
            # the new run is selected; its reused tasks link to the source
            page.wait_for_function(
                "location.hash.startsWith('#dag/broken/recovery-')"
            )
            page.wait_for_function(
                "document.getElementById('dgMeta').textContent"
                ".includes('2 tasks rerun · 2 results reused')"
            )
            page.wait_for_function(
                "document.getElementById('dgTasks').textContent"
                ".includes('Reused result')"
            )
            assert page.is_visible("#dgRecoveryResults")
            # "Source run" opens the failed run.
            page.click("#dgMeta [data-source-run]")
            page.wait_for_function(
                "(h) => location.hash === h",
                arg="#dag/broken/" + run_key,
            )
        runs = daemon.api("GET", "/dags/broken/runs")[1]["runs"]
        assert sorted(r["kind"] for r in runs) == ["manual", "recovery"]
    finally:
        daemon.stop()


def test_recovery_with_a_stale_plan_shows_the_409_and_retries(
    browser, tmp_path
):
    """Display a stale-plan error and keep the recovery review open.

    The daemon rejects a plan whose token no longer matches. The page offers
    a retry, and a new preview lets the operator start recovery.
    """
    daemon, run_key = _failed_daemon(tmp_path)
    try:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "broken")
            page.wait_for_selector("#dgRuns tr.dagrun .rpill.failed")
            page.wait_for_function(
                "!document.getElementById('dgRecoverBtn').disabled"
            )
            # Replace the preview token in the request to simulate a plan
            # that the daemon has invalidated.
            handler = page.faults.rewrite(
                r"/dags/broken/runs/[^/]+/recover",
                lambda body: dict(body, planToken="0" * 64),
            )
            page.click("#dgRecoverBtn")
            page.wait_for_selector("#dgRecoveryGo")
            page.faults.clear(r"/dags/broken/runs/[^/]+/recover", handler)
            page.click("#dgRecoveryGo")
            assert "err" in e2e.wait_toast(
                page, "recovery preview is stale; preview again"
            )
            page.wait_for_selector("#dgRecoveryError")
            assert page.get_attribute("#dgRecoveryError", "role") == "alert"
            assert "preview is stale" in page.inner_text("#dgRecoveryError")
            assert page.inner_text("#dgRecoveryGo") == (
                "Retry reviewed recovery"
            )
            assert page.is_enabled("#dgRecoveryGo")
            # Retry sends the same reviewed request.
            page.click("#dgRecoveryGo")
            page.wait_for_function(
                "(n) => window.performance.getEntriesByType('resource')"
                ".filter((e) => e.name.endsWith('/recover')).length >= n",
                arg=3,
            )
            sent = [b for p, b in _posts(page) if not b["dryRun"]]
            assert len(sent) == 2 and sent[0] == sent[1]
            # A new preview provides a valid token, so recovery starts.
            page.click("#dgRecoveryDismiss")
            page.click("#dgRecoverBtn")
            page.wait_for_selector("#dgRecoveryGo")
            page.click("#dgRecoveryGo")
            assert "ok" in e2e.wait_toast(page, "Recovery started · 1 run")
        runs = daemon.api("GET", "/dags/broken/runs")[1]["runs"]
        assert sorted(r["kind"] for r in runs) == ["manual", "recovery"]
    finally:
        daemon.stop()


def test_recovery_of_chosen_values_without_the_params_scope_shows_the_403(
    browser, tmp_path
):
    """Display the refusal when a token may not reuse a run's values.

    A token that holds `control` alone can preview the recovery of a run
    that stores a chosen value. When it starts the recovery, the daemon
    answers 403 and creates no run, and the page shows the reason under the
    preview.
    """
    dag = e2e.diamond_dag("broken", gate=False, fail=True)
    dag["params"] = [{"name": "limit", "type": "integer", "default": 10}]
    auth = {
        "authTokens": [
            {"value": "ctl-token", "scopes": ["control"], "label": "ci"},
            {
                "value": "ops-token",
                "scopes": ["control", "params"],
                "label": "ops",
            },
        ]
    }
    daemon = e2e.Daemon(tmp_path, auth=auth, dags=[dag])
    daemon.start()
    try:
        status, body = daemon.api(
            "POST", "/dags/broken/trigger", "ops-token", {"params": {"limit": 3}}
        )
        assert status == 200, body
        daemon.wait_dag_state("broken", body["runKey"], "failed", "ops-token")
        with e2e.open_page(
            browser, daemon.url, token="ctl-token", allow=("403",)
        ) as page:
            _open_dag(page, "broken")
            page.wait_for_selector("#dgRuns tr.dagrun .rpill.failed")
            page.wait_for_function(
                "!document.getElementById('dgRecoverBtn').disabled"
            )
            # the preview needs `control` alone
            page.click("#dgRecoverBtn")
            page.wait_for_selector("#dgRecoveryGo")
            page.click("#dgRecoveryGo")
            page.wait_for_selector("#dgRecoveryError")
            assert page.get_attribute("#dgRecoveryError", "role") == "alert"
            assert (
                "token 'ci' does not grant the 'params' permission required "
                "to recover a run with parameter values other than the "
                "declared defaults"
            ) in page.inner_text("#dgRecoveryError")
        runs = daemon.api("GET", "/dags/broken/runs", "ops-token")[1]["runs"]
        assert [r["kind"] for r in runs] == ["manual"]
    finally:
        daemon.stop()


# --------------------------------------------------------------------------
# deep links
# --------------------------------------------------------------------------


def test_dag_deep_links(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[e2e.diamond_dag("diamond")]) as daemon:
        first = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", first)
        second = daemon.trigger_dag("diamond")
        daemon.wait_gate("diamond", second)
        # a DAG link opens the runs tab on the newest run
        with e2e.open_page(browser, daemon.url + "#dag/diamond") as page:
            page.wait_for_selector('#dagDrawer[aria-hidden="false"]')
            assert page.inner_text("#dgName") == "diamond"
            page.wait_for_selector(
                '#dagDrawer .dpane.active[data-dpane="runs"]'
            )
            page.wait_for_function(
                "document.querySelectorAll('#dgRuns tr.dagrun').length === 2"
            )
        # a run link opens that run's tasks, not the newest run's
        url = daemon.url + "#dag/diamond/" + first
        with e2e.open_page(browser, url) as page:
            page.wait_for_selector(
                '#dagDrawer .dpane.active[data-dpane="tasks"]'
            )
            _wait_task_state(page, "gate", "running")
            assert (
                page.get_attribute("#dgRuns tr.dagrun.active", "data-runkey")
                == first
            )
            assert page.evaluate("location.hash") == "#dag/diamond/" + first
            # approving here decides the linked run, not the newest
            page.faults.record()
            page.click('#dgTasks [data-approve="gate"]')
            e2e.wait_toast(page, "approved gate")
            assert _posts(page)[0][0] == (
                "/dags/diamond/runs/{}/tasks/gate/decision".format(first)
            )
            # Changing the URL fragment opens the linked run when no job
            # drawer is open.
            page.evaluate("(h) => { location.hash = h; }", "#dag/diamond")
            page.wait_for_selector(
                '#dagDrawer .dpane.active[data-dpane="runs"]'
            )
        assert daemon.dag_run("diamond", second)["state"] == "running"
        # an unknown DAG opens nothing
        with e2e.open_page(browser, daemon.url + "#dag/nope") as page:
            page.wait_for_selector("#dagRows tr[data-dag]")
            assert page.get_attribute("#dagDrawer", "aria-hidden") == "true"


# --------------------------------------------------------------------------
# branching: rule badges and skip reasons
# --------------------------------------------------------------------------


def _py(code):
    """An argv command, so the task needs no shell on any platform."""
    import sys

    return [sys.executable, "-c", code]


def _branch_dag(name="branch", full="pass"):
    """extract -> (full, incremental) -> publish, with a failure handler.

    ``incremental`` skips itself with exit 99; ``full`` runs ``full``.
    """
    return {
        "name": name,
        "tasks": [
            {"id": "extract", "command": _py("pass")},
            {
                "id": "full",
                "dependsOn": ["extract"],
                "command": _py(full),
                "skipExitCodes": [99],
            },
            {
                "id": "incremental",
                "dependsOn": ["extract"],
                "command": _py("import sys; sys.exit(99)"),
                "skipExitCodes": [99],
            },
            {
                "id": "publish",
                "dependsOn": ["full", "incremental"],
                "triggerRule": "none_failed_min_one_success",
                "command": _py("pass"),
            },
            {
                "id": "alert",
                "dependsOn": ["full", "incremental", "publish"],
                "triggerRule": "all_done_min_one_failed",
                "command": _py("pass"),
            },
        ],
    }


def test_branch_shows_rule_badges_and_skip_reasons(browser, tmp_path):
    with e2e.Daemon(tmp_path, dags=[_branch_dag()]) as daemon:
        run_key = daemon.trigger_dag("branch")
        daemon.wait_dag_state("branch", run_key, "success")
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "branch")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            _wait_task_state(page, "publish", "success")
            assert _task_states(page) == {
                "extract": "success",
                "full": "success",
                "incremental": "skipped",
                "publish": "success",
                "alert": "skipped",
            }
            rows = page.evaluate(
                """() => Object.fromEntries(
                  [...document.querySelectorAll('#dgTasks tbody tr')].map(
                    (tr) => { const badge = tr.querySelector('.rulebadge');
                      const why = tr.querySelector('.skipwhy'); return [
                      tr.cells[0].querySelector('b').textContent,
                      { rule: badge && badge.textContent,
                        ruleTitle: badge && badge.getAttribute('title'),
                        why: why && why.textContent }]; }))"""
            )
            # only a task with a non-default rule carries a badge
            assert rows["extract"] == {
                "rule": None,
                "ruleTitle": None,
                "why": None,
            }
            assert rows["publish"]["rule"] == "1+ success"
            assert rows["publish"]["ruleTitle"] == (
                "triggerRule: none_failed_min_one_success"
            )
            assert rows["alert"]["rule"] == "1+ failed"
            # each skipped task says why
            assert rows["incremental"]["why"] == "skipped itself, exit code 99"
            assert rows["alert"]["why"] == (
                "all_done_min_one_failed: no upstream failed"
            )
            assert rows["full"]["why"] is None

            _tab(page, "graph")
            page.wait_for_selector("#dgGraph svg g.node")
            nodes = page.evaluate(
                """() => Object.fromEntries(
                  [...document.querySelectorAll('#dgGraph g.node')].map(
                    (g) => { const rule = g.querySelector('text.rule');
                      return [g.getAttribute('data-gtask'),
                        { title: g.querySelector('title').textContent,
                          rule: rule && rule.textContent }]; }))"""
            )
            assert nodes["extract"] == {
                "title": "extract · success",
                "rule": None,
            }
            assert nodes["full"]["title"] == (
                "full · success · skips on exit 99"
            )
            assert nodes["incremental"]["title"] == (
                "incremental · skipped (skipped itself, exit code 99)"
                " · skips on exit 99"
            )
            assert nodes["publish"] == {
                "title": "publish · success"
                " · triggerRule: none_failed_min_one_success",
                "rule": "1+ success",
            }
            assert nodes["alert"]["rule"] == "1+ failed"
            assert nodes["alert"]["title"] == (
                "alert · skipped (all_done_min_one_failed: no upstream failed)"
                " · triggerRule: all_done_min_one_failed"
            )


def test_recovery_preview_lists_the_branch_that_stays_skipped(
    browser, tmp_path
):
    dag = _branch_dag("branch", full="import sys; sys.exit(1)")
    with e2e.Daemon(tmp_path, dags=[dag]) as daemon:
        run_key = daemon.trigger_dag("branch")
        run = daemon.wait_dag_state("branch", run_key, "failed")
        # the handler ran: the full load failed
        assert run["tasks"]["alert"]["state"] == "success"
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "branch")
            page.wait_for_selector("#dgRuns tr.dagrun .rpill.failed")
            page.wait_for_function(
                "!document.getElementById('dgRecoverBtn').disabled"
            )
            page.click("#dgRecoverBtn")
            page.wait_for_selector("#dgRecoveryGo")
            page.click("#dgRecovery summary")
            detail = page.inner_text("#dgRecovery details")
            assert "Run: alert, full, publish" in detail
            assert "Reuse: extract, incremental" in detail
            assert (
                "Stays skipped: incremental (skipped itself, exit code 99)"
                in page.inner_text("#dgRecovery .recskips")
            )


def test_task_that_succeeds_with_a_nonzero_code_reads_as_a_success(
    browser, tmp_path
):
    dag = {
        "name": "sync",
        "tasks": [
            {
                "id": "copy",
                "command": _py("import sys; sys.exit(1)"),
                "successExitCodes": [0, 1],
            },
            {"id": "report", "dependsOn": ["copy"], "command": _py("pass")},
        ],
    }
    with e2e.Daemon(tmp_path, dags=[dag]) as daemon:
        run_key = daemon.trigger_dag("sync")
        run = daemon.wait_dag_state("sync", run_key, "success")
        assert run["tasks"]["copy"]["exitCode"] == 1
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "sync")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            _wait_task_state(page, "report", "success")
            assert _task_states(page) == {
                "copy": "success",
                "report": "success",
            }
            chip = "#dgTasks tbody tr:nth-child(1) .exit"
            # the chip keeps the code and takes the color of a passing task
            assert page.inner_text(chip) == "1"
            assert page.get_attribute(chip, "class") == "exit zero"


# --------------------------------------------------------------------------
# run parameters: the form, its field errors, the run drawer, the scope
# --------------------------------------------------------------------------


def _param_dag(name="deploy", schedule=None):
    """One task behind a declaration with every kind of form field."""
    dag = {
        "name": name,
        "params": [
            {
                "name": "target",
                "default": "staging",
                "allowed": ["staging", "prod"],
                "description": "Environment to deploy to",
            },
            {
                "name": "batch_size",
                "type": "integer",
                "default": 500,
                "minimum": 1,
                "maximum": 10000,
            },
            {"name": "dry", "type": "boolean", "default": False},
            {"name": "note", "default": "none", "maxLength": 16},
        ],
        "tasks": [{"id": "release", "command": _py("pass")}],
    }
    if schedule:
        dag["schedule"] = schedule
    return dag


def _blank_choice_dag():
    """Two lists that allow the empty string: one with a different default,
    and one that is required, which only a workflow without a schedule can
    declare."""
    return {
        "name": "deploy",
        "params": [
            {"name": "suffix", "default": "-beta", "allowed": ["", "-beta"]},
            {"name": "ticket", "required": True, "allowed": ["", "OPS-1"]},
        ],
        "tasks": [{"id": "release", "command": _py("pass")}],
    }


def _param_errors(page):
    return page.evaluate(
        """() => Object.fromEntries(
          [...document.querySelectorAll('#paramFields .paramfield')]
            .map((f) => [f.getAttribute('data-param'),
                         f.querySelector('.perr').textContent])
            .filter(([, text]) => text))"""
    )


def _param_form_closed(page):
    page.wait_for_function(
        "!document.getElementById('paramWrap').classList.contains('open')"
    )


def _list_options(page, field):
    """Each option of a list field as its value and its label."""
    return page.evaluate(
        "(id) => [...document.getElementById(id).options]"
        ".map((o) => [o.value, o.textContent])",
        field,
    )


def test_trigger_opens_a_form_for_a_workflow_with_params(browser, tmp_path):
    dags = [_param_dag(), e2e.diamond_dag("plain", gate=False)]
    with e2e.Daemon(tmp_path, dags=dags) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            # a workflow that declares nothing stays one click
            page.wait_for_selector('#dagRows [data-dagtrigger="plain"]')
            _click(page, '#dagRows [data-dagtrigger="plain"]')
            e2e.wait_toast(page, "triggered plain")
            assert not page.is_visible("#paramWrap .modal")
            assert _posts(page)[-1] == ("/dags/plain/trigger", None)

            _click(page, '#dagRows [data-dagtrigger="deploy"]')
            page.wait_for_selector("#paramWrap.open")
            assert page.inner_text("#paramTitle") == "Run deploy"
            # each field starts at the declared default
            assert page.evaluate(
                """() => [...document.querySelectorAll(
                    '#paramFields .paramfield')].map((f) => {
                      const c = f.querySelector('input, select');
                      return [f.getAttribute('data-param'), c.tagName,
                              c.type === 'checkbox' ? c.checked : c.value];
                    })"""
            ) == [
                ["target", "SELECT", "staging"],
                ["batch_size", "INPUT", "500"],
                ["dry", "INPUT", False],
                ["note", "INPUT", "none"],
            ]
            assert "Environment to deploy to" in page.inner_text(
                '#paramFields [data-param="target"] .phint'
            )
            assert "1 to 10000" in page.inner_text(
                '#paramFields [data-param="batch_size"] .phint'
            )
            # text that is not a value of the type never leaves the page
            sent = len(_posts(page))
            page.fill("#paramF1", "lots")
            page.click("#paramGo")
            page.wait_for_function(
                """() => document.querySelector(
                    '#paramFields [data-param="batch_size"] .perr'
                ).textContent"""
            )
            assert _param_errors(page) == {
                "batch_size": "batch_size must be an integer"
            }
            assert len(_posts(page)) == sent
            # the daemon's reasons land under their fields
            page.fill("#paramF1", "20000")
            page.evaluate(
                "document.getElementById('paramF3').value = 'y'.repeat(17)"
            )
            page.click("#paramGo")
            page.wait_for_function(
                "document.getElementById('paramError').textContent"
            )
            assert _param_errors(page) == {
                "batch_size": "batch_size must be at most 10000",
                "note": "note must be at most 16 characters",
            }
            assert "invalid parameters for workflow 'deploy'" in (
                page.inner_text("#paramError")
            )
            assert page.is_visible("#paramWrap .modal")
            assert daemon.api("GET", "/dags/deploy/runs")[1]["runs"] == []
            # a valid map starts the run and closes the dialog
            page.select_option("#paramF0", "prod")
            page.fill("#paramF1", "250")
            page.check("#paramF2")
            page.fill("#paramF3", "hotfix")
            page.click("#paramGo")
            e2e.wait_toast(page, "triggered deploy")
            _param_form_closed(page)
            values = {
                "target": "prod",
                "batch_size": 250,
                "dry": True,
                "note": "hotfix",
            }
            assert _posts(page)[-1] == (
                "/dags/deploy/trigger",
                {"params": values},
            )
            run = daemon.api("GET", "/dags/deploy/runs")[1]["runs"][0]
            stored = daemon.dag_run("deploy", run["runKey"])
            assert stored["params"] == values
            # the run drawer lists the values the run stores
            _open_dag(page, "deploy")
            page.wait_for_function(
                "document.getElementById('dgParams').style.display !== 'none'"
            )
            shown = page.inner_text("#dgParams")
            for text in ("target prod", "batch_size 250", "dry true"):
                assert text in shown
            # Escape closes the dialog without a request, and the drawer
            # behind it stays open
            sent = len(_posts(page))
            page.click("#dgTrigger")
            page.wait_for_selector("#paramWrap.open")
            page.keyboard.press("Escape")
            _param_form_closed(page)
            assert len(_posts(page)) == sent
            assert page.get_attribute("#dagDrawer", "aria-hidden") == "false"


def test_param_form_sends_the_empty_choice_of_a_list(browser, tmp_path):
    trigger = '#dagRows [data-dagtrigger="deploy"]'
    with e2e.Daemon(tmp_path, dags=[_blank_choice_dag()]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            page.wait_for_selector(trigger)
            _click(page, trigger)
            page.wait_for_selector("#paramWrap.open")
            # the default is selected, and the option above it is the
            # declared ""
            assert page.input_value("#paramF0") == "-beta"
            page.select_option("#paramF0", index=0)
            page.select_option("#paramF1", "OPS-1")
            page.click("#paramGo")
            e2e.wait_toast(page, "triggered deploy")
            _param_form_closed(page)
            values = {"suffix": "", "ticket": "OPS-1"}
            # the request carries "", so the daemon does not fill in the
            # default
            assert _posts(page)[-1] == (
                "/dags/deploy/trigger",
                {"params": values},
            )
        run = daemon.api("GET", "/dags/deploy/runs")[1]["runs"][0]
        assert daemon.dag_run("deploy", run["runKey"])["params"] == values


def test_param_form_tells_the_empty_choice_from_the_placeholder(
    browser, tmp_path
):
    trigger = '#dagRows [data-dagtrigger="deploy"]'
    with e2e.Daemon(tmp_path, dags=[_blank_choice_dag()]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            page.wait_for_selector(trigger)
            _click(page, trigger)
            page.wait_for_selector("#paramWrap.open")
            # the option after `choose…` is the declared "", and the dialog
            # sends it; `suffix` stays at its default and out of the request
            page.select_option("#paramF1", index=1)
            page.click("#paramGo")
            e2e.wait_toast(page, "triggered deploy")
            _param_form_closed(page)
            assert _posts(page)[-1] == (
                "/dags/deploy/trigger",
                {"params": {"ticket": ""}},
            )
            run = daemon.api("GET", "/dags/deploy/runs")[1]["runs"][0]
            assert daemon.dag_run("deploy", run["runKey"])["params"] == {
                "suffix": "-beta",
                "ticket": "",
            }
            # the two options have different labels, and `choose…`, which a
            # required list opens on, leaves the parameter out
            _click(page, trigger)
            page.wait_for_selector("#paramWrap.open")
            assert _list_options(page, "paramF1") == [
                ["", "choose…"],
                ["", "(empty)"],
                ["OPS-1", "OPS-1"],
            ]
            page.click("#paramGo")
            page.wait_for_function(
                "document.getElementById('paramError').textContent"
            )
            assert _param_errors(page) == {"ticket": "ticket is required"}
            assert _posts(page)[-1] == ("/dags/deploy/trigger", None)
            assert len(daemon.api("GET", "/dags/deploy/runs")[1]["runs"]) == 1


def test_an_unchanged_param_form_sends_no_values(browser, tmp_path):
    scale = {
        "name": "scale",
        "schedule": "0 0 1 1 *",
        "params": [
            {"name": "ratio", "type": "number", "default": 1.0},
            {"name": "label", "default": "base"},
        ],
        "tasks": [{"id": "resize", "command": _py("pass")}],
    }
    with e2e.Daemon(tmp_path, dags=[scale]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            page.wait_for_selector('#dagRows [data-dagtrigger="scale"]')
            _click(page, '#dagRows [data-dagtrigger="scale"]')
            page.wait_for_selector("#paramWrap.open")
            # the declared default 1.0 has the stored form 1, and a typed
            # "1.0" equals it
            assert page.input_value("#paramF0") == "1"
            page.fill("#paramF0", "1.0")
            page.click("#paramGo")
            e2e.wait_toast(page, "triggered scale")
            _param_form_closed(page)
            assert _posts(page)[-1] == ("/dags/scale/trigger", None)
            # an unchanged backfill dialog sends no `params` key either
            _open_dag(page, "scale")
            page.click("#dgBackfillBtn")
            page.fill("#dgBfFrom", "2025-12-30")
            page.fill("#dgBfTo", "2026-01-02")
            page.click("#dgBfGo")
            page.wait_for_selector("#paramWrap.open")
            page.click("#paramGo")
            assert "ok" in e2e.wait_toast(page, "▦ backfill queued (1 run)")
            assert _posts(page)[-1] == (
                "/dags/scale/backfill",
                {"from": "2025-12-30", "to": "2026-01-02"},
            )
        runs = daemon.api("GET", "/dags/scale/runs")[1]["runs"]
        assert len(runs) == 2
        for run in runs:
            stored = daemon.dag_run("scale", run["runKey"])["params"]
            # the declared default, which a control-only token can recover.
            # A whole number is stored as an integer, the form the page
            # shows and a client sends back.
            assert stored == {"ratio": 1, "label": "base"}
            assert type(stored["ratio"]) is int


def test_backfill_sends_the_form_values(browser, tmp_path):
    nightly = _param_dag("nightly", schedule="0 0 1 1 *")
    with e2e.Daemon(tmp_path, dags=[nightly]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "nightly")
            page.click("#dgBackfillBtn")
            page.fill("#dgBfFrom", "2025-12-30")
            page.fill("#dgBfTo", "2026-01-02")
            page.click("#dgBfGo")
            page.wait_for_selector("#paramWrap.open")
            assert page.inner_text("#paramTitle") == "Backfill nightly"
            assert page.inner_text("#paramGo") == "Run backfill"
            page.select_option("#paramF0", "prod")
            page.click("#paramGo")
            assert "ok" in e2e.wait_toast(page, "▦ backfill queued (1 run)")
            assert _posts(page)[-1] == (
                "/dags/nightly/backfill",
                {
                    "from": "2025-12-30",
                    "to": "2026-01-02",
                    "params": {"target": "prod"},
                },
            )
        run = daemon.api("GET", "/dags/nightly/runs")[1]["runs"][0]
        stored = daemon.dag_run("nightly", run["runKey"])
        assert stored["params"] == {
            "target": "prod",
            "batch_size": 500,
            "dry": False,
            "note": "none",
        }


# What the daemon answers when a range holds more dates than one backfill
# covers. The tests serve it in place of creating 100 runs.
_NEXT_FROM = "2025-12-30T00:00:00+00:00"
_TRUNCATED = {
    "ok": True,
    "created": 100,
    "existing": 0,
    "runKeys": [],
    "existingRunKeys": [],
    "truncated": True,
    "nextFrom": _NEXT_FROM,
}
_BACKFILL = "/dags/nightly/backfill"


def test_a_truncated_backfill_leaves_the_form_on_the_rest(browser, tmp_path):
    nightly = e2e.diamond_dag("nightly", gate=False)
    nightly["schedule"] = "0 0 1 1 *"
    with e2e.Daemon(tmp_path, dags=[nightly]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "nightly")
            page.click("#dgBackfillBtn")
            page.fill("#dgBfFrom", "2000-01-01")
            page.fill("#dgBfTo", "2026-01-02")
            page.faults.json(_BACKFILL, _TRUNCATED, method="POST")
            page.click("#dgBfGo")
            assert "warn" in e2e.wait_toast(
                page,
                "▦ backfill queued (100 runs). The range holds more dates: "
                "run the backfill again to continue from " + _NEXT_FROM,
            )
            # the form stays open, with From on the first date not reached
            assert page.is_visible("#dgBackfill")
            assert page.input_value("#dgBfFrom") == _NEXT_FROM
            assert page.inner_text("#dgBfNote") == (
                "The server stopped at its limit for one backfill. Run it "
                "again to continue from " + _NEXT_FROM + "."
            )
            # the same button sends the rest, and a whole range closes it
            page.faults.clear(_BACKFILL)
            page.click("#dgBfGo")
            assert "ok" in e2e.wait_toast(page, "▦ backfill queued (1 run)")
            assert _posts(page)[-1] == (
                _BACKFILL,
                {"from": _NEXT_FROM, "to": "2026-01-02"},
            )
            page.wait_for_function(
                "document.getElementById('dgBackfill').style.display === "
                "'none'"
            )
            assert page.text_content("#dgBfNote") == ""
        runs = daemon.api("GET", "/dags/nightly/runs")[1]["runs"]
        assert [r["logicalDate"] for r in runs] == [
            "2026-01-01T00:00:00+00:00"
        ]


def test_a_truncated_backfill_keeps_the_form_values(browser, tmp_path):
    nightly = _param_dag("nightly", schedule="0 0 1 1 *")
    with e2e.Daemon(tmp_path, dags=[nightly]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.faults.record()
            _open_dag(page, "nightly")
            page.click("#dgBackfillBtn")
            page.fill("#dgBfFrom", "2000-01-01")
            page.fill("#dgBfTo", "2026-01-02")
            page.click("#dgBfGo")
            page.wait_for_selector("#paramWrap.open")
            page.select_option("#paramF0", "prod")
            page.faults.json(_BACKFILL, _TRUNCATED, method="POST")
            page.click("#paramGo")
            e2e.wait_toast(page, "The range holds more dates")
            # the dialog stays open with its values, and says what Run does
            assert page.is_visible("#paramWrap .modal")
            assert page.input_value("#paramF0") == "prod"
            assert page.inner_text("#paramMsg") == (
                "The server stopped at its limit for one backfill. Run "
                "again to continue from " + _NEXT_FROM + " with these values."
            )
            page.faults.clear(_BACKFILL)
            page.click("#paramGo")
            assert "ok" in e2e.wait_toast(page, "▦ backfill queued (1 run)")
            _param_form_closed(page)
            assert _posts(page)[-1] == (
                _BACKFILL,
                {
                    "from": _NEXT_FROM,
                    "to": "2026-01-02",
                    "params": {"target": "prod"},
                },
            )
        run = daemon.api("GET", "/dags/nightly/runs")[1]["runs"][0]
        assert daemon.dag_run("nightly", run["runKey"])["params"]["target"] == (
            "prod"
        )


def _without_params(body):
    """A start or trigger answer as a daemon that ignores the body sends
    it: with no ``params`` map."""
    body.pop("params", None)
    return body


def _with_other_target(body):
    body["params"]["target"] = "staging"
    return body


def test_a_trigger_that_does_not_confirm_its_values_warns(browser, tmp_path):
    trigger = '#dagRows [data-dagtrigger="deploy"]'
    path = r"/dags/deploy/trigger"

    def run_with_prod(page):
        _click(page, trigger)
        page.wait_for_selector("#paramWrap.open")
        page.select_option("#paramF0", "prod")
        page.click("#paramGo")

    with e2e.Daemon(tmp_path, dags=[_param_dag()]) as daemon:
        with e2e.open_page(browser, daemon.url) as page:
            page.wait_for_selector(trigger)
            # a daemon that takes the values echoes them: no warning
            run_with_prod(page)
            assert "ok" in e2e.wait_toast(page, "▶ triggered deploy")
            _param_form_closed(page)
            # one that ignores the body starts the run with the defaults
            page.faults.rewrite(path, _without_params)
            run_with_prod(page)
            assert "warn" in e2e.wait_toast(
                page,
                "▶ triggered deploy, but the server did not confirm the "
                "values, so the run may use the defaults",
            )
            _param_form_closed(page)
            # an answer with another value names the parameter
            page.faults.clear(path)
            page.faults.rewrite(path, _with_other_target)
            run_with_prod(page)
            assert "warn" in e2e.wait_toast(
                page,
                "▶ triggered deploy, but the run stores other values for "
                "target",
            )
        assert len(daemon.api("GET", "/dags/deploy/runs")[1]["runs"]) == 3


def test_param_form_is_hidden_without_the_params_scope(browser, tmp_path):
    auth = {
        "authToken": {"value": e2e.FULL_TOKEN},
        "authTokens": [
            {
                "value": e2e.CONTROL_TOKEN,
                "scopes": ["control"],
                "label": "operator",
            }
        ],
    }
    with e2e.Daemon(tmp_path, auth=auth, dags=[_param_dag()]) as daemon:
        with e2e.open_page(
            browser, daemon.url, token=e2e.CONTROL_TOKEN, wait_rows=False
        ) as page:
            page.faults.record()
            page.wait_for_selector('#dagRows [data-dagtrigger="deploy"]')
            # `control` alone: one click, no body, the declared defaults
            _click(page, '#dagRows [data-dagtrigger="deploy"]')
            e2e.wait_toast(page, "triggered deploy")
            assert not page.is_visible("#paramWrap .modal")
            assert _posts(page)[-1] == ("/dags/deploy/trigger", None)
        run = daemon.api("GET", "/dags/deploy/runs", e2e.CONTROL_TOKEN)[1][
            "runs"
        ][0]
        stored = daemon.dag_run("deploy", run["runKey"], e2e.CONTROL_TOKEN)
        assert stored["params"] == {
            "target": "staging",
            "batch_size": 500,
            "dry": False,
            "note": "none",
        }
        assert stored["triggeredBy"] == "operator"
        # the all-scopes token gets the form
        with e2e.open_page(
            browser, daemon.url, token=e2e.FULL_TOKEN, wait_rows=False
        ) as page:
            page.wait_for_selector('#dagRows [data-dagtrigger="deploy"]')
            _click(page, '#dagRows [data-dagtrigger="deploy"]')
            page.wait_for_selector("#paramWrap.open")


# --------------------------------------------------------------------------
# when: the condition marker and the condition skip reason
# --------------------------------------------------------------------------


def _when_dag(name="cond"):
    """extract -> (full, incremental) -> publish, each branch behind `when:`.

    A run with the default ``mode`` skips ``full`` and runs ``incremental``,
    whose XCom comparison holds because ``extract`` publishes nothing.
    """
    return {
        "name": name,
        "params": [
            {
                "name": "mode",
                "default": "incremental",
                "allowed": ["incremental", "full"],
            },
            {"name": "limit", "type": "integer", "default": 5},
        ],
        "tasks": [
            {"id": "extract", "command": _py("pass")},
            {
                "id": "full",
                "dependsOn": ["extract"],
                "command": _py("pass"),
                "when": [
                    {"param": "mode", "equals": "full"},
                    {"param": "limit", "lessThan": 10},
                ],
            },
            {
                "id": "incremental",
                "dependsOn": ["extract"],
                "command": _py("pass"),
                "when": [
                    {"param": "mode", "notEquals": "full"},
                    {
                        "xcom": {"task": "extract", "key": "row_count"},
                        "notIn": ["0", "none"],
                    },
                ],
            },
            {
                "id": "publish",
                "dependsOn": ["full", "incremental"],
                "triggerRule": "none_failed_min_one_success",
                "command": _py("pass"),
            },
        ],
    }


def test_when_shows_a_marker_and_the_condition_that_skipped_a_task(
    browser, tmp_path
):
    with e2e.Daemon(tmp_path, dags=[_when_dag()]) as daemon:
        run_key = daemon.trigger_dag("cond")
        run = daemon.wait_dag_state("cond", run_key, "success")
        assert run["tasks"]["incremental"]["whenMet"] is True
        with e2e.open_page(browser, daemon.url) as page:
            _open_dag(page, "cond")
            page.wait_for_selector("#dgRuns tr.dagrun.active")
            _tab(page, "tasks")
            _wait_task_state(page, "publish", "success")
            assert _task_states(page) == {
                "extract": "success",
                "full": "skipped",
                "incremental": "success",
                "publish": "success",
            }
            rows = page.evaluate(
                """() => Object.fromEntries(
                  [...document.querySelectorAll('#dgTasks tbody tr')].map(
                    (tr) => { const badge = tr.querySelector('.whenbadge');
                      const why = tr.querySelector('.skipwhy'); return [
                      tr.cells[0].querySelector('b').textContent,
                      { when: badge && badge.textContent,
                        whenTitle: badge && badge.getAttribute('title'),
                        why: why && why.textContent }]; }))"""
            )
            # only a task with a condition carries the badge
            assert rows["extract"] == {
                "when": None,
                "whenTitle": None,
                "why": None,
            }
            assert rows["publish"]["when"] is None
            assert rows["full"]["when"] == "when"
            # each comparison in the configuration's words, numbers included
            assert rows["full"]["whenTitle"] == (
                "when: param mode equals full; param limit lessThan 10"
            )
            assert rows["incremental"]["whenTitle"] == (
                "when: param mode notEquals full; "
                "xcom extract/row_count notIn 0, none"
            )
            # the skipped task says which comparison did not hold
            assert rows["full"]["why"] == (
                "param mode equals full: the value is incremental"
            )
            assert rows["incremental"]["why"] is None

            _tab(page, "graph")
            page.wait_for_selector("#dgGraph svg g.node")
            nodes = page.evaluate(
                """() => Object.fromEntries(
                  [...document.querySelectorAll('#dgGraph g.node')].map(
                    (g) => [g.getAttribute('data-gtask'),
                      { title: g.querySelector('title').textContent,
                        when: !!g.querySelector('path.when') }]))"""
            )
            assert nodes["extract"] == {
                "title": "extract · success",
                "when": False,
            }
            assert nodes["full"] == {
                "title": "full · skipped (param mode equals full: the value "
                "is incremental) · when: param mode equals full; param "
                "limit lessThan 10",
                "when": True,
            }
            assert nodes["incremental"] == {
                "title": "incremental · success · when: param mode "
                "notEquals full; xcom extract/row_count notIn 0, none",
                "when": True,
            }
            assert nodes["publish"]["when"] is False
