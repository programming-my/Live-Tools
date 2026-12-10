# Live Tools

A desktop app for eBay Live sellers and editors: automatically downloads the
replay once a live event ends, extracts pinned-auction overlays and short
clips from it, and - while an event is actually live - shows a real-time chat
and auction overlay you can capture in OBS.

## Download and install (macOS)

1. Go to the [Releases page](https://github.com/programming-my/Live-Tools/releases)
   and download the `.zip` under the latest release.
2. Unzip it (double-click the `.zip` if your browser didn't already), and
   drag **Live Tools.app** wherever you'd like to keep it (e.g. your
   Applications folder).
3. Double-click to launch it. **This app isn't signed**, so the first time
   you open it, macOS will refuse and say it's "damaged" or "can't be
   opened." To get past that one-time warning:
   - Right-click (or Control-click) the app → **Open** → **Open** again in
     the dialog that pops up, **or**
   - Go to **System Settings → Privacy & Security**, scroll down, and click
     **"Open Anyway"** next to the message about Live Tools.
4. Your default browser opens automatically to the app's UI. The app keeps
   running in the background (there's no Dock window) - to quit it, right-
   click its Dock icon and choose **Quit**, or Cmd+Q while it's the active
   app.

Downloaded replays, clip exports, and overlay exports are saved to
`~/Downloads/eBay Live Tools` by default. You can change this from the
**⚙ Settings** menu in the top-right corner of the app, which also shows the
installed version and a **Check for Updates** button.

## Download and install (Windows)

1. Go to the [Releases page](https://github.com/programming-my/Live-Tools/releases)
   and download the Windows `.zip` under the latest release.
2. Unzip it, and run **Live Tools.exe** inside (keep the whole unzipped
   folder together - the `.exe` depends on the other files next to it).
3. **This app isn't signed**, so Windows will show a blue "Windows protected
   your PC" SmartScreen warning the first time you run it. Click **More
   info**, then **Run anyway**.
4. Your default browser opens automatically to the app's UI. Unlike on a Mac,
   there's no taskbar window - look for the app's icon in the system tray
   (bottom-right, near the clock; click the **^** arrow to see hidden icons
   if it's not visible). Right-click it to reopen the browser tab or to
   **Quit**.

Downloaded replays, clip exports, and overlay exports are saved under your
user's Downloads folder by default, same as on macOS, and are configurable
from the same **⚙ Settings** menu.

## Features

### Live Replay Downloader
Paste an eBay Live event URL once the event has ended and click **Download
Replay** - it checks the event once and starts downloading right away if a
replay is ready, logging progress in real time. If the event hasn't ended
yet, it tells you so plainly instead of waiting around in the background;
just try again once it has.

To line up more than one, paste a URL and click **Add to Queue** instead -
queued events download one after another. Add to Queue is only enabled
while a download is already in progress (otherwise there's nothing to
queue behind - use Download Replay directly).

### Export Auction Overlay
Extracts an auction overlay into its own short video file with a blue
background, for editors to key against. Paste an event URL and, optionally,
a listing's title (or part of it) - it searches the event's whole
pin/listing history for every matching occurrence (an item run more than
once during the live - re-pinned, or relisted after not selling the first
time - produces more than one), then fetches and renders each one as its
own clip/output file. Leave the title blank to export the whole event
instead. Works even for an event you never downloaded a replay of,
rendering directly from the event's own data instead.

### Download Clip
Extracts short clips by timestamp from an event's replay. Reuses an
already-downloaded file if you have one; otherwise it fetches just the
handful of segments covering the requested range directly from the replay
manifest (seconds, not a full download - seeking ffmpeg directly into a
remote replay stream turned out unreliable on some events, occasionally
producing a corrupt, near-empty clip instead of an error) and clips from
that. Falls back to downloading the full replay only if the targeted fetch
isn't possible for a given event. Clips are cut fast (no re-encoding), so
the exact start/end may land a couple seconds off from what you typed,
snapping to the nearest keyframe in the source.

### Chat and Auction Monitor
A live, browser-source-friendly overlay for events that are currently live:
the current auction card (title/price/winner/countdown) plus a live chat
panel, updating in real time while the event is live. Paste an event URL
into this section and click **Start watching**; each watched event then
gives you:
- **Open Talent View** - the overlay page with chat font-size controls visible.
- **Copy OBS URL** - the same page with controls hidden, for a clean
  browser-source capture in OBS. Optimized for an exact 1080x1920 browser
  source, but scales cleanly to whatever size you actually resize it to
  (portrait, landscape, square, anything between) instead of clipping -
  past a landscape aspect ratio, chat and the auction card reflow into a
  side-by-side layout to use the wide space instead of just shrinking.

Both links work on this machine right away, with no setup - no tunnel
needed to watch locally. To use them from anywhere else, click
**Connect Tunnel**: a [Cloudflare quick tunnel](https://github.com/cloudflare/cloudflared)
carries the same links out to the internet, and once it's up, **Open Talent
View**/**Copy OBS URL** automatically switch to that shareable address
instead of the local one - nothing else to change. Only the overlay pages
themselves are ever reachable through it - the downloader, queue, and
settings stay local-only no matter what. There's no login on the overlay
pages, so once the tunnel is connected, treat the link as sensitive **for
as long as the app is running** (not just while an event is being
watched), and it stops working once the app quits (a fresh link is
generated next time). The same button becomes **Disconnect Tunnel** once
it's connected (or still connecting) - click it to tear the tunnel down
(or abort a connection attempt in progress), which reverts **Open Talent
View**/**Copy OBS URL** back to local-only addresses.

Card visibility is pin-driven, not timer-based: it appears the moment an
item is pinned ("starting soon"), moves through live bidding once the
auction starts, and - once the auction ends - stays up showing the winner's
name until the item is actually unpinned.

**OBS tip:** uncheck "Shutdown source when not visible" on the browser
source, or the connection will keep dropping/reconnecting whenever the scene
isn't active. The overlay has a transparent background by default.

**Viewing full-screen on iOS:** Safari has no reliable in-page fullscreen
API for arbitrary web pages. To get a chrome-free view there, open the
overlay URL in Safari, tap the Share icon → **Add to Home Screen**, then
open it from the home screen icon instead of Safari - it launches in
"standalone" mode with no URL bar or tab bar.

## Notes

- Detection relies on scraping eBay's page HTML/JSON for status markers and
  replay manifest URLs, so it may need updating if eBay changes their page
  structure.
- Only one download (outside the queue) runs at a time.
- There's no authentication on this app - it's meant to run locally on your
  own machine, not be exposed to the internet.

## Running from source (for development)

```bash
cd ebay-live-downloader
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app:app --reload --port 8000
```

Then open http://localhost:8000. This runs the exact same app as the
packaged `.app`, just from source - useful for development, or for running
on Linux/Windows where the packaged build isn't available. It also starts a
second internal server on port 8766 for the overlay-only `edge_app` (see
`tunnel.py`), matching the packaged build.

To test the shareable Talent View / OBS URL links from source, install
`cloudflared` separately (e.g. `brew install cloudflared`) - the packaged
builds bundle it automatically, but a source checkout relies on it being on
your `PATH`.
