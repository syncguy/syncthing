import json
from html.parser import HTMLParser
from pathlib import Path

class Inputs(HTMLParser):
    def __init__(self):
        super().__init__()
        self.fields = []
    def handle_starttag(self, tag, attrs):
        if tag == "input":
            self.fields.append(dict(attrs))
    handle_startendtag = handle_starttag

root = Path("gui/default")
editor = (root / "syncthing/folder/editFolderModalView.html").read_text()
parser = Inputs()
parser.feed(editor)
field, = [f for f in parser.fields if f.get("name") == "weakHashMinSizeMiB"]
assert field["ng-model"] == "currentFolder.weakHashMinSizeMiB"
assert field["type"] == "number"
assert field["min"] == "0" and field["step"] == "1" and field["max"] == "8796093022207"
assert "required" in field
en = json.loads((root / "assets/lang/lang-en.json").read_text())
ru = json.loads((root / "assets/lang/lang-ru.json").read_text())
strings = ["Rolling Adler-32 minimum file size","Zero disables shifted-block search only. A positive value enables search for files of at least this size. Adler-32 signature collection is independent of this setting.","By block count","Find shifted blocks in the previous local file to reduce network traffic. Missing Adler-32 signatures are calculated when possible; received signatures are preserved. Searching may increase disk and CPU load.","The minimum file size must be a whole number from 0 to 8796093022207 MiB.","Copied from shifted blocks","Incomplete progress data"]
progress = (root / "syncthing/transfer/neededFilesModalView.html").read_text()
for key in strings:
    assert en[key] == key and ru[key] and ru[key] != key, key
    assert key in editor or key in progress, key
assert "Zero disables Rolling Adler-32. A positive value enables it for files of at least this size." not in editor
assert "Calculate Adler-32 signatures for new or changed files when scanning." not in editor
assert "currentFolder.type != 'receiveencrypted' && currentFolder.type != 'sendonly'" in editor
print("Rolling Adler-32 GUI field and EN/RU strings: PASS")
