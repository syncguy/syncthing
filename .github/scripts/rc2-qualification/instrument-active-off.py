from pathlib import Path
changes = {
    "lib/model/rollingfinder.go": [("weakhash.NewFinderWithStats(searchCtx, fd,", "weakhash.NewFinderWithStats(searchCtx, qualificationReader(ctx, fd, before.Size()),")],
    "lib/model/rollingcoordinator.go": [("func (c *rollingCoordinator) release(g *rollingGrant) {", "func (c *rollingCoordinator) release(g *rollingGrant) {\n\tdefer qualificationSlotReleased(c)")],
}
for path, replacements in changes.items():
    p = Path(path)
    s = p.read_text()
    for old,new in replacements:
        assert s.count(old) == 1, old
        s = s.replace(old,new)
    p.write_text(s)
