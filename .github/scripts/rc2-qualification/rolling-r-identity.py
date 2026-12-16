import hashlib, json, os, pathlib
root = pathlib.Path(os.environ["RUNNER_TEMP"])
info = {"workflowCommit":os.environ["GITHUB_SHA"],"runner":"linux-amd64","CGO_ENABLED":0}
for kind, commit in (("original",os.environ["ORIGINAL_SHA"]),("modified",os.environ["GITHUB_SHA"])):
    info[kind] = {"commit":commit,"sha256":hashlib.sha256((root/"r-bins"/kind).read_bytes()).hexdigest(),
                  "version":(root/"r-reports"/("version-"+kind+".txt")).read_text().strip()}
(root/"r-reports"/"build-identity.json").write_text(json.dumps(info,indent=2))
