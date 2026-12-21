#!/usr/bin/env python3
"""Real Chromium against a disposable Syncthing GUI; replay deterministic inputs."""
import argparse
import copy
import importlib.util
import json
import os
from pathlib import Path
import re
import time
import traceback
import urllib.parse
import xml.etree.ElementTree as ET

from playwright.sync_api import sync_playwright, expect

spec = importlib.util.spec_from_file_location("rolling_lab", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)

TEMPLATE = "syncthing/transfer/neededFilesModalView.html"
CONTROLLER = "syncthing/core/syncthingController.js"
TOOLTIP = "syncthing/core/tooltipDirective.js"
FOLDER_EDITOR = "syncthing/folder/editFolderModalView.html"
EXACT = {
    "total": 2, "reused": 1, "copiedFromOrigin": 1, "copiedFromOriginShifted": 1,
    "copiedFromElsewhere": 0, "pulled": 0, "pulling": 0, "bytesTotal": 100,
    "bytesDone": 100, "pendingBytes": 0,
    "sourcesV1": {k: {"blocks": 0, "bytes": 0} for k in
                  ("temp", "nativeOrigin", "nativeOther", "zero", "finderSame", "finderShifted", "network")}
}
EXACT["sourcesV1"]["temp"] = {"blocks": 1, "bytes": 83}
EXACT["sourcesV1"]["finderShifted"] = {"blocks": 1, "bytes": 17}


def capture_old(root, binary, assets, report):
    nodes = []
    try:
        nodes = [lab.Node(root, i, "orig", binary) for i in range(2)]
        for node in nodes:
            node.configure(nodes, 0)
            tree = ET.parse(node.config)
            opts = tree.getroot().find("options")
            lab.setxml(opts, "progressUpdateIntervalS", 1)
            lab.setxml(opts, "maxSendKbps", 128)
            lab.setxml(opts, "limitBandwidthInLan", "true")
            tree.write(node.config, encoding="utf-8", xml_declaration=True)
        nodes[0].start()
        lab.ENV["STGUIASSETS"] = str(assets)
        try:
            nodes[1].start()
        finally:
            lab.ENV.pop("STGUIASSETS", None)
        lab.all_connected(nodes)
        src, dst = nodes
        (src.data / lab.FILE).write_bytes(lab.NEW)
        src.api(f"db/scan?folder={lab.FOLDER}", "POST")
        def get_progress():
            events = dst.api("events?events=DownloadProgress&since=0&timeout=1") or []
            for event in reversed(events):
                if event["type"] != "DownloadProgress":
                    continue
                stats = event["data"].get(lab.FOLDER, {}).get(lab.FILE)
                if stats and 0 < stats["bytesDone"] < stats["bytesTotal"]:
                    lab.check("sourcesV1" not in stats, "old server unexpectedly emitted new contract")
                    return event
            return None
        event = lab.wait("actual old partial DownloadProgress", get_progress, timeout=45)
        report["oldEvent"] = event
        report["oldVersion"] = dst.api("system/version")
        print("OLD_CAPTURE", json.dumps(event), flush=True)
        return nodes, dst, event["data"][lab.FOLDER][lab.FILE]
    except BaseException:
        for node in reversed(nodes):
            node.stop()
        raise


def cases():
    result = [("exact", copy.deepcopy(EXACT), 100, "exact")]
    for name in ("missing-source", "negative", "fraction", "unsafe", "over-total", "pending-over", "wrong-type"):
        s = copy.deepcopy(EXACT)
        if name == "missing-source":
            del s["sourcesV1"]["zero"]
        elif name == "negative":
            s["sourcesV1"]["temp"]["bytes"] = -1
        elif name == "fraction":
            s["sourcesV1"]["temp"]["blocks"] = 1.5
        elif name == "unsafe":
            s["bytesTotal"] = 2**53
        elif name == "over-total":
            s["bytesDone"] = 101
        elif name == "pending-over":
            s["pendingBytes"] = 10
        elif name == "wrong-type":
            s["sourcesV1"]["temp"]["bytes"] = "83"
        result.append((name, s, 100, "invalid"))
    empty = copy.deepcopy(EXACT)
    for k in ("total", "reused", "copiedFromOrigin", "copiedFromOriginShifted", "bytesTotal", "bytesDone"):
        empty[k] = 0
    for k in empty["sourcesV1"]:
        empty["sourcesV1"][k] = {"blocks": 0, "bytes": 0}
    result.extend([("empty", empty, 0, "exact"), ("absent", {}, 0, "legacy")])
    for name in ("no-shifted", "all-shifted", "pending-tiny", "large-safe"):
        s = copy.deepcopy(empty)
        s["total"] = 1
        s["bytesTotal"] = s["bytesDone"] = 100
        if name == "no-shifted":
            s["reused"] = 1
            s["sourcesV1"]["temp"] = {"blocks": 1, "bytes": 100}
        elif name == "pending-tiny":
            s.update(total=2, reused=1, pulling=1, bytesTotal=10000, bytesDone=9999, pendingBytes=1)
            s["sourcesV1"]["temp"] = {"blocks": 1, "bytes": 9999}
        else:
            s["copiedFromOrigin"] = s["copiedFromOriginShifted"] = 1
            if name == "large-safe":
                s["bytesTotal"] = s["bytesDone"] = 2**53-1
            s["sourcesV1"]["finderShifted"] = {"blocks": 1, "bytes": s["bytesTotal"]}
        result.append((name, s, 99.99 if name == "pending-tiny" else 100, "exact"))
    for name in ("nan", "infinity"):
        result.append((name, copy.deepcopy(EXACT), 100, "invalid"))
    return result


def browser_page(browser, node, language, old, inputs, assets, reports, results, form_results):
    context = browser.new_context(locale=language, viewport={"width": 1150, "height": 800},
                                  has_touch=True, device_scale_factor=1)
    page = context.new_page()
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.on("console", lambda msg: print("BROWSER_ERROR", msg.text, flush=True) if msg.type == "error" else None)
    url = f"http://127.0.0.1:{node.port}"
    # Only the two input feeds are controlled; the full actual GUI, controller,
    # Angular, Bootstrap, translations, config, status and version are served
    # by the running binary. Old progress is captured above, not synthesized.
    def feed_events(route):
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(route.request.url).query)
        if "limit" in query:
            route.fulfill(json=[{"id": 1, "type": "Starting", "data": {}}])
        else:
            time.sleep(0.12)
            route.fulfill(json=[])
    page.route("**/rest/events?*", feed_events)
    page.route("**/rest/db/need?*", lambda route: route.fulfill(json={
        "progress": [{"name": lab.FILE, "size": 100, "flags": 0}],
        "queued": [], "rest": [], "page": 1, "perpage": 10}))
    # Pagination requires the need count; retain the actual server response.
    def need_count(route):
        response = route.fetch()
        data = response.json()
        data["needTotalItems"] = 1
        route.fulfill(response=response, json=data)
    page.route("**/rest/db/status?*", need_count)
    translations = json.loads((assets/"default/assets/lang"/f"lang-{language}.json").read_text())
    def tr(key):
        return translations.get(key, key)
    prefix = ("old" if old else "candidate") + "-" + language
    try:
        page.goto(url, wait_until="domcontentloaded")
        page.wait_for_function("""folder => {
            const s = window.angular && angular.element(document.documentElement).scope();
            return s && s.folders && s.folders[folder] && s.model[folder] && s.version && s.version.version
                && document.querySelector('#needed.modal');
        }""", arg=lab.FOLDER, timeout=30000)
        page.evaluate("""lang => angular.element(document.documentElement).injector().get('LocaleService').useLocale(lang, true)""", language)
        expect(page.locator("html")).to_have_attribute("lang", language, timeout=10000)
        version = page.evaluate("angular.element(document.documentElement).scope().version.version")
        lab.check(version == ("v2.2.0" if old else "v2.2.0-rh"), "wrong GUI backend")
        for asset in (TEMPLATE, CONTROLLER, TOOLTIP, FOLDER_EDITOR):
            response = page.request.get(url + "/" + asset)
            lab.check(response.ok, "missing asset " + asset)
            actual_hash = lab.sha(response.body())
            expected_hash = lab.sha((assets / "default" / asset).read_bytes())
            lab.check(actual_hash == expected_hash, "GUI asset is not exact source: " + asset)
            print("ASSET", prefix, asset, actual_hash, flush=True)
        page.evaluate("folder => {const s = angular.element(document.documentElement).scope(); s.$apply(() => s.showNeed(folder));}", lab.FOLDER)
        modal = page.locator("#needed")
        expect(modal).to_be_visible()
        expect(modal.locator("tr").filter(has_text=lab.FILE)).to_be_visible()
        bar = modal.get_by_role("progressbar")
        for case, stats, expected_percent, mode in inputs:
            record = {"case": prefix + "-" + case, "version": version, "expectedPercent": expected_percent,
                      "expectedMode": mode, "result": "FAIL"}
            try:
                page.evaluate("""([folder, file, stats, name]) => {
                    if (name === 'nan') stats.sourcesV1.temp.bytes = NaN;
                    if (name === 'infinity') stats.sourcesV1.temp.bytes = Infinity;
                    const s = angular.element(document.documentElement).scope();
                    s.$apply(() => s.$broadcast('DownloadProgress', {data: {[folder]: {[file]: stats}}}));
                }""", [lab.FOLDER, lab.FILE, stats, case])
                expect(bar).to_be_visible(timeout=5000)
                lab.check(bar.get_attribute("aria-valuemin") == "0" and bar.get_attribute("aria-valuemax") == "100",
                          "wrong accessible bounds")
                lab.check(bar.bounding_box()["width"] > 0 and bar.bounding_box()["height"] > 0, "invisible actual progressbar")
                value = float(bar.get_attribute("aria-valuenow"))
                text = bar.get_attribute("aria-valuetext")
                widths = bar.locator(".progress-bar").evaluate_all(
                    "nodes => nodes.map(n => parseFloat(n.style.width))")
                lab.check(abs(value - expected_percent) < 0.00001, f"aria value {value} vs {expected_percent}")
                lab.check(len(widths) == 5 and all(0 <= w <= 100 for w in widths) and sum(widths) <= 100.00001,
                          f"bad DOM widths: {widths}")
                lab.check(not re.search(r"NaN|Infinity|undefined", text), "invalid accessible text")
                for key in ("Progress", "Copied from shifted blocks", "Downloaded"):
                    lab.check(tr(key) in text, f"missing translated label {key}: {text}")
                lab.check((tr("By block count") in text) == (mode != "exact"), "wrong approximate marker")
                lab.check((tr("Incomplete progress data") in text) == (mode == "invalid"), "wrong invalid marker")
                if case == "exact":
                    lab.check(widths[:2] == [83, 17] and "17" in text, "wrong exact byte proportions")
                if case == "pending-tiny":
                    lab.check(0 < widths[4] < 1 and abs(widths[4]-0.01) < 0.00001, "tiny pending width rounded incorrectly")
                if case == "all-shifted" or case == "large-safe":
                    lab.check(widths[1] == 100 and sum(widths) == 100, "shifted double counted")
                if case == "no-shifted":
                    lab.check(widths[0] == 100 and widths[1] == 0, "unexpected shifted width")
                # Actual Chromium accessibility tree, not just the HTML attributes.
                cdp = context.new_cdp_session(page)
                try:
                    doc = cdp.send("DOM.getDocument")["root"]["nodeId"]
                    nid = cdp.send("DOM.querySelector", {"nodeId": doc, "selector": "#needed [role=progressbar]"})["nodeId"]
                    ax = next(n for n in cdp.send("Accessibility.getPartialAXTree", {"nodeId": nid})["nodes"]
                              if n.get("role", {}).get("value") == "progressbar")
                finally:
                    cdp.detach()
                record.update(actualPercent=value, ariaText=text, widths=widths, ax=ax)
                named = not ax.get("ignored") and ax.get("name", {}).get("value") == tr("Progress") + ": " + lab.FILE
                record["accessibleNameOK"] = named
                axval = ax.get("value", {}).get("value")
                # Chromium exposes aria-valuetext as value or separate property.
                vals = [p["value"]["value"] for p in ax.get("properties", []) if p["name"] == "valuetext"]
                lab.check(isinstance(axval, (int, float)) and abs(axval-value)<0.0001, "AX numeric value mismatch")
                lab.check(ax.get("description", {}).get("value") == text, "AX accessible description mismatch")
                record["axValueTextRawMatches"] = text in vals
                if text not in vals:
                    # Chromium CDP can represent UTF-8 bytes as Latin-1 in this
                    # property. Preserve raw AX data and require exact reversible
                    # recovery, independently of the correctly decoded description.
                    decoded = []
                    for v in vals:
                        try:
                            decoded.append(v.encode("latin-1").decode("utf-8"))
                        except (UnicodeError, AttributeError):
                            pass
                    lab.check(text in decoded, "AX progressbar missing value text")
                    record["axValueTextTransport"] = "latin1-utf8-reversible"
                else:
                    record["axValueTextTransport"] = "literal"
                desc = bar.get_attribute("aria-describedby")
                tip = modal.locator("#" + desc)
                expect(tip).to_have_count(1)
                readout = modal.locator(".rh-readout")
                expect(readout).to_be_visible()
                expect(readout).to_contain_text(tr("Shifted blocks"))
                lab.check(readout.evaluate("el => el.scrollWidth <= el.clientWidth + 1"),
                          "clipped progress readout")
                fill = bar.locator(".rh-shifted")
                fraction = fill.evaluate("el => parseFloat(el.style.width)")
                lab.check(0 <= fraction <= 100, "invalid shifted segment")
                if case in ("exact", "all-shifted", "no-shifted", "empty"):
                    lab.check(fraction == (100 if case in ("exact", "all-shifted") else 0),
                              "incorrect shifted segment")
                if case in ("exact", "old-wire"):
                    bar.focus()
                    expect(bar).to_be_focused()
                    expect(tip).to_be_visible()
                    expect(tip).to_contain_text(tr("Copied from shifted blocks"))
                    expect(readout).to_be_hidden()
                    lab.check(tip.evaluate("el => el.scrollWidth <= el.clientWidth + 1"),
                              "clipped progress tooltip")
                    page.screenshot(path=str(reports / (record["case"] + "-focus.png")))
                    page.keyboard.press("Escape")
                    expect(tip).to_be_hidden()
                    expect(modal).to_be_visible()
                    expect(bar).to_be_focused()
                    bar.tap()
                    expect(tip).to_be_visible()
                    page.keyboard.press("Tab")
                    expect(bar).not_to_be_focused()
                    expect(tip).to_be_hidden()
                    modal.locator(".modal-title").hover()
                    bar.hover()
                    expect(tip).to_be_visible()
                    modal.locator(".modal-title").hover()
                    expect(tip).to_be_hidden()
                    page.screenshot(path=str(reports / (record["case"] + ".png")))
                lab.check(named, "AX progressbar missing accessible name")
                record["result"] = "PASS"
            except Exception:
                record["error"] = traceback.format_exc()
                page.screenshot(path=str(reports / (record["case"] + "-FAIL.png")))
                if not modal.is_visible():
                    # A failed Escape behavior can close the modal; keep other
                    # checks independent by reopening it with the real controller.
                    page.evaluate("folder => {const s = angular.element(document.documentElement).scope(); s.$apply(() => s.showNeed(folder));}", lab.FOLDER)
                    expect(modal).to_be_visible()
            finally:
                results.append(record)
                print("CASE", json.dumps(record, ensure_ascii=False), flush=True)
        if modal.is_visible():
            modal.locator("button[data-dismiss=modal]").click()
            expect(modal).to_be_hidden()
            expect(modal.locator('[role="tooltip"]:visible')).to_have_count(0)
        # Also exercise the real Angular form and old-server default. No save
        # is submitted, so the disposable server's actual configuration is unchanged.
        form_record = {"case":prefix + "-threshold", "result":"FAIL", "values":[]}
        try:
            before = node.api(f"config/folders/{lab.FOLDER}")
            panel = page.locator("#folders-0 > .panel").filter(has_text=lab.FOLDER)
            panel.locator("button.panel-heading").click()
            expect(panel.locator(".panel-body")).to_be_visible()
            shortcut = panel.locator('a[ng-click="editShiftedBlockSearch(folder)"]')
            if old:
                expect(shortcut).to_have_count(0)
                page.evaluate("""folder => {const s = angular.element(document.documentElement).scope();
                    s.$apply(() => s.editFolderExisting(s.folders[folder], '#folder-advanced'));}""", lab.FOLDER)
            else:
                expect(panel.locator('th[id^="shifted-search-"]')).to_contain_text(tr("Shifted Block Search"))
                expect(shortcut).to_have_text(tr("From {%size%} MiB").replace("{{size}}", "1"))
                shortcut.click()
            editor = page.locator("#editFolder")
            expect(editor).to_be_visible()
            field = editor.locator("#weakHashMinSizeMiB")
            expect(field).to_be_visible()
            if not old:
                expect(field).to_be_focused()
                expect(field).to_be_in_viewport()
            expected = 0 if old else 1
            expect(field).to_have_value(str(expected))
            lab.check(field.get_attribute("aria-required") == "true", "missing required accessibility state")
            expect(editor.locator('label[for="weakHashMinSizeMiB"]')).to_contain_text(tr("Rolling Adler-32 minimum file size"))
            expect(editor.locator("#weakHashMinSizeHelp")).to_contain_text(tr(
                "Zero disables shifted-block search only. A positive value enables search for files of at least this size. Adler-32 signature collection is independent of this setting."))
            for value, valid in (("",False),("-1",False),("1.5",False),("8796093022208",False),
                                 ("0",True),("10240",True),("8796093022207",True)):
                field.fill(value)
                page.wait_for_function("""valid => {
                    const f = document.querySelector('#weakHashMinSizeMiB');
                    return f && f.classList.contains(valid ? 'ng-valid' : 'ng-invalid');
                }""", arg=valid, timeout=5000)
                native = field.evaluate("f => f.validity.valid")
                lab.check(native == valid, f"native validation mismatch for {value}")
                form_record["values"].append({"value":value,"expectedValid":valid,"actualValid":native})
            page.screenshot(path=str(reports / (form_record["case"] + ".png")))
            editor.locator("button[data-dismiss=modal]").click()
            expect(editor).to_be_hidden()
            after = node.api(f"config/folders/{lab.FOLDER}")
            lab.check(before.get("weakHashMinSizeMiB") == after.get("weakHashMinSizeMiB"), "test modified actual server")
            if not old:
                expect(shortcut).to_have_text(tr("From {%size%} MiB").replace("{{size}}", "1"))
            # Check the instance-wide fields against real EN/RU translations,
            # including absence on an older backend and browser validation.
            opts_before = node.api("config/options")
            page.evaluate("""() => {const s = angular.element(document.documentElement).scope();
                s.$apply(() => s.advanced());}""")
            advanced = page.locator("#advanced")
            expect(advanced).to_be_visible()
            advanced.locator("#advancedDefaultsHeading").click()
            group = advanced.locator("#advancedDefaultRollingHeading")
            if old:
                expect(group).to_have_count(0)
            else:
                expect(group).to_be_visible()
                expect(group).to_contain_text(tr("Default Shifted Block Search"))
                group.click()
                scan = advanced.locator("#rollingScanMaxGiB")
                pct = advanced.locator("#rollingMinRemainingPct")
                active = advanced.locator("#rollingMaxActiveImages")
                expect(active).to_have_value("0")
                expect(advanced.locator('label[for="rollingMaxActiveImages"]')).to_contain_text(tr("Maximum simultaneously processed images"))
                expect(scan).to_be_visible()
                expect(pct).to_be_visible()
                expect(scan).to_have_value("64")
                expect(pct).to_have_value("2")
                expect(advanced.locator('label[for="rollingScanMaxGiB"]')).to_contain_text(tr("Maximum old file scan, GiB"))
                expect(advanced.locator('label[for="rollingMinRemainingPct"]')).to_contain_text(tr("Eligible remainder threshold, % of new file size"))
                save = advanced.locator('button[ng-click="saveAdvanced()"]')
                for v in ("", "0", "129", "1.5"):
                    scan.fill(v)
                    expect(save).to_be_disabled()
                scan.fill("96")
                for v in ("", "-1", "101", "2.5"):
                    pct.fill(v)
                    expect(save).to_be_disabled()
                pct.fill("0")
                for v in ("", "-1", "2.5"):
                    active.fill(v)
                    expect(save).to_be_disabled()
                active.fill("3")
                expect(save).to_be_enabled()
                page.screenshot(path=str(reports / (form_record["case"] + "-instance.png")))
                save.click()
                expect(advanced).to_be_hidden()
                lab.wait("saved instance limit", lambda: node.api("config/options")["rollingMaxActiveImages"] == 3)
                page.evaluate("""() => {const s = angular.element(document.documentElement).scope();
                    s.$apply(() => s.advanced());}""")
                expect(advanced).to_be_visible()
                group = advanced.locator("#advancedDefaultRollingHeading")
                if not group.is_visible():
                    advanced.locator("#advancedDefaultsHeading").click()
                expect(group).to_be_visible()
                if not active.is_visible():
                    group.click()
                expect(active).to_be_visible()
                expect(active).to_have_value("3")
                expect(scan).to_have_value("96")
                expect(pct).to_have_value("0")
                scan.fill("64")
                pct.fill("2")
                active.fill("0")
                save.click()
                expect(advanced).to_be_hidden()
                lab.wait("restored instance settings", lambda: node.api("config/options") == opts_before)
                page.evaluate("""() => {const s = angular.element(document.documentElement).scope();
                    s.$apply(() => s.advanced());}""")
                expect(advanced).to_be_visible()
            advanced.locator("button[data-dismiss=modal]").click()
            expect(advanced).to_be_hidden()
            lab.check(node.api("config/options") == opts_before, "instance form unexpectedly saved")
            form_record["instanceSettings"] = "absent" if old else "validated"
            form_record["initial"] = expected
            form_record["result"] = "PASS"
        except Exception:
            form_record["error"] = traceback.format_exc()
            page.screenshot(path=str(reports / (form_record["case"] + "-FAIL.png")))
        finally:
            form_results.append(form_record)
            print("FORM_CASE", json.dumps(form_record, ensure_ascii=False), flush=True)
        lab.check(not errors, f"uncaught browser errors: {errors}")
    finally:
        context.close()


def main():
    p = argparse.ArgumentParser()
    for arg in ("candidate", "original", "assets", "work", "reports"):
        p.add_argument("--" + arg, type=Path, required=True)
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    args.assets = args.assets.resolve()
    report = {"candidateSHA": os.environ["GITHUB_SHA"], "cases": [], "forms": []}
    nodes = []
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            report["browser"] = "Chromium " + browser.version
            print(report["browser"], flush=True)
            try:
                node = lab.Node(args.work/"candidate", 0, "mod", args.candidate.resolve())
                nodes = [node]
                node.configure(nodes, 1)
                node.start()
                report["candidateVersion"] = node.api("system/version")
                for language in ("en", "ru"):
                    browser_page(browser, node, language, False, cases(), args.assets, args.reports, report["cases"], report["forms"])
                node.stop()
                nodes = []
                nodes, old, stats = capture_old(args.work/"old", args.original.resolve(), args.assets, report)
                denominator = stats["total"]
                remaining = denominator
                done = 0
                for k in ("reused", "copiedFromOrigin", "copiedFromElsewhere", "pulled"):
                    n = min(remaining, max(0, stats.get(k, 0)))
                    remaining -= n
                    done += n
                pct = 100 * done / denominator if denominator else 0
                for language in ("en", "ru"):
                    browser_page(browser, old, language, True, [("old-wire", stats, pct, "legacy")],
                                 args.assets, args.reports, report["cases"], report["forms"])
            finally:
                browser.close()
    except Exception:
        report["fatal"] = traceback.format_exc()
        print(report["fatal"], flush=True)
    finally:
        for node in reversed(nodes):
            node.stop()
        (args.reports/"browser.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
        for log in args.work.rglob("*.log"):
            (args.reports / ("-".join(log.relative_to(args.work).parts))).write_bytes(log.read_bytes())
    passed = sum(r["result"] == "PASS" for r in report["cases"])
    print(f"FINAL: real GUI {passed}/34 PASS", flush=True)
    form_pass = sum(r["result"] == "PASS" for r in report["forms"])
    print(f"FINAL: actual threshold forms {form_pass}/4 PASS", flush=True)
    lab.check(not report.get("fatal") and passed == len(report["cases"]) == 34 and
              form_pass == len(report["forms"]) == 4, "browser qualification incomplete")


if __name__ == "__main__":
    main()
