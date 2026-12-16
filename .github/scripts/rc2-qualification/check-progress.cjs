const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const js = fs.readFileSync('gui/default/syncthing/core/syncthingController.js', 'utf8');
const from = js.indexOf('        function progressView(s) {');
const to = js.indexOf('        $scope.$on(Events.DOWNLOAD_PROGRESS', from);
assert(from >= 0 && to > from);
const view = vm.runInNewContext(js.slice(from, to) + '\nprogressView');
const snapshot = () => ({
    total: 2, reused: 1, copiedFromOrigin: 1, copiedFromOriginShifted: 1,
    copiedFromElsewhere: 0, pulled: 0, pulling: 0, bytesTotal: 100, bytesDone: 100, pendingBytes: 0,
    sourcesV1: {temp: {blocks: 1, bytes: 83}, nativeOrigin: {blocks: 0, bytes: 0},
        nativeOther: {blocks: 0, bytes: 0}, zero: {blocks: 0, bytes: 0}, finderSame: {blocks: 0, bytes: 0},
        finderShifted: {blocks: 1, bytes: 17}, network: {blocks: 0, bytes: 0}}
});
assert.equal(view(snapshot()).exactSources, true);
assert.equal(view(snapshot()).copiedFromOriginShifted, 17);
for (const corrupt of [
    s => { s.bytesDone = 101; }, s => { s.pendingBytes = 17; },
    s => { delete s.sourcesV1.zero; }, s => { s.sourcesV1.temp.bytes = -1; },
    s => { s.sourcesV1.temp.bytes = NaN; }, s => { s.bytesTotal = 2 ** 53; },
    s => { s.sourcesV1.temp.blocks = 1.5; }, s => { s.pulling = 1; }
]) {
    const s = snapshot(); corrupt(s);
    const p = view(s);
    assert.equal(p.exactSources, false); assert.equal(p.invalidSources, true);
    assert(p.reused + p.copiedFromOrigin + p.copiedFromElsewhere + p.pulled + p.pulling <= 100.000001);
}
const old = snapshot(); delete old.sourcesV1;
assert.equal(view(old).exactSources, false);
assert.equal(view(old).invalidSources, false);
const empty = snapshot();
empty.total = empty.reused = empty.copiedFromOrigin = empty.copiedFromOriginShifted = empty.bytesDone = empty.bytesTotal = 0;
empty.sourcesV1.temp = empty.sourcesV1.finderShifted = {blocks: 0, bytes: 0};
assert.equal(view(empty).exactSources, true);
assert.equal(view(empty).donePercent, 0);
console.log('Progress snapshot validation: PASS');
