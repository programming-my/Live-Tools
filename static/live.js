const liveEventUrlInput = document.getElementById("liveEventUrl");
const liveStartBtn = document.getElementById("liveStartBtn");
const liveEventsListEl = document.getElementById("liveEventsList");
const tunnelStatusBadge = document.getElementById("tunnelStatusBadge");
const connectTunnelBtn = document.getElementById("connectTunnelBtn");

const LIVE_STATUS_BADGE_CLASSES = {
  starting: "badge-waiting",
  connecting: "badge-waiting",
  live: "badge-live",
  reconnecting: "badge-active",
  error: "badge-error",
  stopped: "badge-idle",
};

const TUNNEL_STATUS_BADGE_CLASSES = {
  idle: "badge-idle",
  starting: "badge-waiting",
  connected: "badge-live",
  error: "badge-error",
};
const TUNNEL_STATUS_LABELS = {
  idle: "Idle",
  starting: "Starting tunnel",
  connected: "Tunnel connected",
  error: "Tunnel unavailable",
};

// The tunnel is a single app-wide resource (started only by explicitly
// clicking "Connect Tunnel" below), entirely optional and not tied to any
// one watched event - watching an event and using its Talent
// View/OBS URL locally never needs it (see live/session.py's EventSession,
// which no longer has any tunnel coupling at all) - so it gets its own
// small indicator and polling loop rather than living inside
// renderLiveEvents/refreshLiveEvents. Tracked in a module-level variable so
// openTalentView/copyObsUrl can check it synchronously instead of awaiting
// a fresh status fetch on every click.
let currentTunnelStatus = "idle";

// While connectTunnelBtn's own click handler is running, the periodic
// refreshTunnelStatus() poll below leaves its label/disabled state alone -
// otherwise a status response landing mid-click could stomp on the
// "Starting tunnel..."/"Disconnecting..." busy text the handler just set.
let connectTunnelActionInFlight = false;

async function refreshTunnelStatus() {
  const res = await fetch("/api/tunnel-status");
  const data = await res.json();
  currentTunnelStatus = data.status;
  tunnelStatusBadge.className = "badge " + (TUNNEL_STATUS_BADGE_CLASSES[data.status] || "badge-idle");
  tunnelStatusBadge.textContent = TUNNEL_STATUS_LABELS[data.status] || data.status;
  if (connectTunnelActionInFlight) return;
  const isActive = data.status === "connected" || data.status === "starting";
  connectTunnelBtn.textContent = isActive ? "Disconnect Tunnel" : "Connect Tunnel";
  connectTunnelBtn.disabled = false;
}

// connectTunnelBtn is dual-purpose: "Connect Tunnel" while idle/error (starts
// one), "Disconnect Tunnel" while connected/starting (tears down the live
// tunnel, or aborts one still starting) - refreshTunnelStatus() above picks
// the right label, this picks the right action to match.
async function handleConnectTunnelClick() {
  const disconnecting = currentTunnelStatus === "connected" || currentTunnelStatus === "starting";
  connectTunnelActionInFlight = true;
  connectTunnelBtn.disabled = true;
  connectTunnelBtn.textContent = disconnecting ? "Disconnecting..." : "Starting tunnel...";
  try {
    if (disconnecting) {
      tunnelUrlPromise = null; // the tunnel's about to die - don't hand out a cached URL for it
      const res = await fetch("/api/tunnel-disconnect", { method: "POST" });
      if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        throw new Error(body.detail || "Failed to disconnect the tunnel.");
      }
    } else {
      await getTunnelUrl();
    }
  } catch (err) {
    alert(err.message || "Something went wrong.");
  } finally {
    connectTunnelActionInFlight = false;
    await refreshTunnelStatus(); // sets the label/disabled state for whatever actually happened
  }
}

async function startLiveEvent() {
  const url = liveEventUrlInput.value.trim();
  if (!url) {
    alert("Please enter an eBay Live event URL.");
    return;
  }
  const res = await fetch("/api/live/events", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ url }),
  });
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    alert(body.detail || "Failed to start watching that event.");
    return;
  }
  liveEventUrlInput.value = "";
  refreshLiveEvents();
}

async function stopLiveEvent(eventId) {
  await fetch(`/api/live/events/${encodeURIComponent(eventId)}/stop`, { method: "POST" });
  refreshLiveEvents();
}

// Cached across calls (and across every button click) so the tunnel only
// ever gets started once per app run - see /api/tunnel-url (tunnel.py).
let tunnelUrlPromise = null;

function getTunnelUrl() {
  if (!tunnelUrlPromise) {
    tunnelUrlPromise = fetch("/api/tunnel-url")
      .then(async (res) => {
        if (!res.ok) {
          const body = await res.json().catch(() => ({}));
          throw new Error(body.detail || "Could not start the sharing tunnel.");
        }
        return (await res.json()).url;
      })
      .catch((err) => {
        tunnelUrlPromise = null; // let a later click retry instead of caching the failure
        throw err;
      });
  }
  return tunnelUrlPromise;
}

async function withBusyButtonState(button, busyText, action) {
  const originalText = button.textContent;
  button.disabled = true;
  button.textContent = busyText;
  try {
    await action();
  } catch (err) {
    alert(err.message || "Something went wrong.");
  } finally {
    // If the live-events list re-rendered meanwhile, this button is already
    // detached from the page - harmless, the fresh one already shows the
    // normal text.
    button.disabled = false;
    button.textContent = originalText;
  }
}

// Talent View / OBS URL only need the sharing tunnel to be reachable from
// off this machine - locally, the overlay pages work the moment an event
// goes live, tunnel or not (see app.py's /overlay/{event_id}, mounted on
// this same local server). So these use the tunnel's public URL only once
// it's actually connected (started explicitly via "Connect Tunnel" above,
// never by these buttons themselves); otherwise they fall back to this
// page's own local origin, instantly, with no tunnel involved at all.
function overlayBaseUrl() {
  if (currentTunnelStatus === "connected") {
    return getTunnelUrl();
  }
  return Promise.resolve(window.location.origin);
}

function openTalentView(eventId, button) {
  return withBusyButtonState(button, "Opening...", async () => {
    const base = await overlayBaseUrl();
    window.open(`${base}/overlay/${encodeURIComponent(eventId)}`, "_blank");
  });
}

function copyObsUrl(eventId, button) {
  return withBusyButtonState(button, "Copying...", async () => {
    const base = await overlayBaseUrl();
    const url = `${base}/overlay/${encodeURIComponent(eventId)}/mobile`;
    navigator.clipboard.writeText(url).then(
      () => alert("OBS browser-source URL copied to clipboard."),
      () => prompt("Copy this URL:", url),
    );
  });
}

function renderLiveEvents(events) {
  liveEventsListEl.innerHTML = "";
  if (!events || events.length === 0) {
    const empty = document.createElement("div");
    empty.className = "queue-list-empty";
    empty.textContent = "No events being watched yet.";
    liveEventsListEl.appendChild(empty);
    return;
  }

  for (const event of events) {
    const item = document.createElement("div");
    item.className = "live-event-item";

    const header = document.createElement("div");
    header.className = "live-event-item-header";

    const idSpan = document.createElement("span");
    idSpan.className = "live-event-item-id";
    idSpan.textContent = event.event_id;

    const badge = document.createElement("span");
    badge.className = "badge " + (LIVE_STATUS_BADGE_CLASSES[event.status] || "badge-idle");
    badge.textContent = event.status;

    header.appendChild(idSpan);
    header.appendChild(badge);

    const actions = document.createElement("div");
    actions.className = "live-event-item-actions";

    const previewBtn = document.createElement("button");
    previewBtn.className = "secondary";
    previewBtn.textContent = "Open Talent View";
    previewBtn.addEventListener("click", () => openTalentView(event.event_id, previewBtn));

    const copyBtn = document.createElement("button");
    copyBtn.className = "secondary";
    copyBtn.textContent = "Copy OBS URL";
    copyBtn.addEventListener("click", () => copyObsUrl(event.event_id, copyBtn));

    const stopBtn = document.createElement("button");
    stopBtn.textContent = "Stop";
    stopBtn.addEventListener("click", () => stopLiveEvent(event.event_id));

    actions.appendChild(previewBtn);
    actions.appendChild(copyBtn);
    actions.appendChild(stopBtn);

    item.appendChild(header);
    item.appendChild(actions);
    liveEventsListEl.appendChild(item);
  }
}

async function refreshLiveEvents() {
  const res = await fetch("/api/live/events");
  const data = await res.json();
  renderLiveEvents(data.events);
}

liveStartBtn.addEventListener("click", startLiveEvent);
connectTunnelBtn.addEventListener("click", handleConnectTunnelClick);
setInterval(refreshLiveEvents, 2000);
refreshLiveEvents();

setInterval(refreshTunnelStatus, 2000);
refreshTunnelStatus();
