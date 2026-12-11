# Regenerating the dashboard screenshots

The images in `docs/img/dashboard-*.png` are captured off a **real running
fleet** (no mocked data) at a 1680x1050 viewport with `deviceScaleFactor: 2`
(3360x2100 PNGs). The width matters: under `distribution: spread` the board
grows an Owner column and flips the page into its fluid (wide) layout, and
1680 is enough for that plus the 9-node fleet matrix to render without
clipping. To refresh them after a UI change:

1. **Boot the grand tour** (builds the image from the working tree, so your
   local `cronstable/web/index.html` is what gets photographed), then let it
   run before you shoot. Ten to fifteen minutes fills the trend sparklines,
   but the activity heatmap and the run-history tab read against a 24-hour
   window, so leave the fleet up overnight (about 18 hours) for a board as
   dense as the committed set:

   ```shell
   docker compose -f example/grand-tour/docker-compose.yml up --build -d
   ```

   Under `distribution: spread` a node records only the runs it executes
   itself after it seeds its in-memory history from the shared store at
   startup, so meridian-a's board goes stale for the jobs other nodes own.
   Restart just that node a few minutes before shooting and its board
   carries the whole fleet's history:

   ```shell
   docker compose -f example/grand-tour/docker-compose.yml restart meridian-a
   ```

2. **Run the capture script** (needs `playwright` + its Chromium in the
   environment; shots land in a `shots/` directory next to the script). All
   the capture jobs live in one `capture.py` behind a target subcommand
   (`dashboard`, `tui`, `showcase`, `logo`, `logs`); each target
   keeps the flags and output paths its old standalone script had:

   ```shell
   python docs/screenshots/capture.py dashboard                    # everything
   python docs/screenshots/capture.py dashboard dashboard-overview # one shot
   ```

   The script stages the board deliberately: it starts a CPU-burner and a
   deliberate failure for the hero shot, triggers DAG runs (including parking
   `release-train` on its approval gate), and saves the staged incident
   (the four `db-health-*` failures) for last so earlier frames stay clean.

3. **The log-tail closeup** uses a separate one-job daemon whose job actually
   produces a colorful multi-line stream (the grand-tour jobs are terse
   one-liners). Run it from the checkout, not an installed release (the
   closeup photographs whichever dashboard that daemon bundles), then
   capture:

   ```shell
   python -m cronstable -c docs/screenshots/logs-demo.yaml &
   python docs/screenshots/capture.py logs
   ```

4. **The pendulum-logo loops** (`logo-balance` + `logo-balance-light`, each a
   24-bit `.webp` primary with a `.gif` twin) need no daemon at all: the
   script serves the working tree itself, unhooks the page's own animation
   loop, and steps the mark's cart/double-pendulum simulation frame-by-frame
   at an exact 50 fps, so the recording is deterministic, true-speed physics.
   Unlike the live page there is no ambient breeze: between events the mark
   stands dead still, and the only disturbances are the theme-hop glitches,
   each of which knocks the pendulum with a random direction and magnitude
   (one hop cuts the signal outright for a full collapse and a verified
   catch on reconnect; the final state settles sub-pixel onto frame 0, so
   the loop seam is invisible). Still stretches are encoded as long frame
   *durations* rather than frames, which is how the 3-minute loop stays
   about the size of the old 40-second one. The whole choreography is
   seed-searched headlessly through the page's own sim before anything is
   captured. Needs Pillow alongside playwright:

   ```shell
   python docs/screenshots/capture.py logo
   ```

5. **The terminal-dashboard set** (`docs/img/tui-*.png`) comes off the same
   running grand-tour fleet, staged the same way: the real
   `cronstable.tui.TuiApp` is driven headless against meridian-a (a scripted
   key queue and an in-memory terminal stand in for the tty), and the
   captured ANSI frames are rasterized to PNG through Playwright's Chromium
   at deviceScaleFactor 2, in a terminal-window card set in Cascadia Mono
   (glyphs that font lacks are measured and boxed to their cell, so a
   fallback face cannot shift the rest of the row):

   ```shell
   python docs/screenshots/capture.py tui                 # everything
   python docs/screenshots/capture.py tui tui-overview    # one shot
   ```

   The incident shots (`tui-incident*`, `tui-wallboard`) wait for the
   fleet's simulated outage window (the `db-health-*` jobs only fail while
   the UTC minute is 15-19), so a full run can idle up to ~55 minutes
   before shooting them — run those three when the window is close, or let
   it wait.

6. Review the PNGs, then copy the keepers over `docs/img/` (re-saving with
   Pillow's `optimize=True` shaves a few percent).

## Regenerating the animated hero reel + theme row

The README's two animated loops — `docs/img/dashboard-reel.webp` (the hero
tour) and `docs/img/dashboard-themes.webp` (the ten-theme sweep), each with a
`.gif` twin — are built in two steps off the **same running grand-tour fleet**
as the stills above (so boot it first, per step 1, and let it warm):

```shell
# 1. capture the source stills: each marquee screen is shot once, then
#    re-shot under a rotation of themes AND the accessibility prefs (sans
#    interface font, colour-vision palette, larger UI scale) by driving the
#    dashboard's own settings <select>s live — so the frames are pixel-stable
#    and only the palette / font / scale changes. Frames land in ./reel/.
python docs/screenshots/capture.py showcase                 # every scene
python docs/screenshots/capture.py showcase overview a11y   # just some

# 2. stitch the stills into the loops (needs Pillow; no daemon):
python docs/screenshots/build_reel.py                       # both
python docs/screenshots/build_reel.py reel                  # just the hero
```

`build_reel.py` keeps the files small by treating each held screen as one
long-duration frame and **cutting hard** between screens (a cut costs zero
frames). The hero reel stays in **one style throughout** — the light standard
theme, terminal monospace — and gets its variety from the different screens it
tours. The theme + font showcase is the theme row, which cuts through the
overview under all ten themes, each in both the monospace and the readable
sans interface font. Both loops are cut-only (no soft dissolve frames), so
every frame is a pristine still and they run at full 1600px / q94. Tune the
`SEGMENTS` timeline and per-asset width/quality at the top of the script and
re-run — it writes straight to `docs/img/`.

Notes:

* `shots/` and `reel/` are untracked scratch output (gitignored): raw captures
  land there for review, and only the keepers copied over `docs/img/` are
  committed. Everything in them is regenerable by the scripts above, so there
  is nothing to preserve.
* The scripts intercept `GET /version` and substitute the next release number
  so the header doesn't show a long `setuptools-scm` dev string.
* The clean shots wait for a quiet minute of the grand tour's deterministic
  failure calendar by themselves (the `db-health-*` outage runs :15-:19 UTC;
  see `example/grand-tour/README.md`). The web `dashboard` and `showcase`
  targets do not wait *for* that window, so run their incident shots
  (`dashboard-incident*`, `dashboard-wallboard`; `incident-timeline`,
  `wallboard`) as a subset inside it; the `tui` target waits by itself.
* `data-quality-gate` certifies green only on even UTC hours (its
  `check-volume` task fails on odd ones), so shoot `dashboard-dag-graph`
  and the reel's `dag-graph` scene in an even hour.
* Screenshot prefs are seeded through `localStorage` (`cronstable.boot`,
  `cronstable.zen`, `cronstable.theme`, ...); the context needs `bypass_csp: true`
  (the page CSP has no `unsafe-eval`) and `reduced_motion: "no-preference"`
  (headless Chromium otherwise suppresses the boot POST screen).
* With no saved theme, the dashboard follows the system color scheme, and
  headless Chromium reports a light one. The web targets save the `standard`
  theme before the page loads (`PIN_THEME` in `capture.py`), so every still
  starts on the dark default.
* The header mark is a live pendulum simulation, so the still-capture scripts
  park it balanced at exact upright the moment it mounts (an init-script hook
  around `CronstableLogo.mountGlyph` — see `PARK_HOOK` in `capture.py`); every
  frame is then pixel-identical across themes, fonts, and reloads.
