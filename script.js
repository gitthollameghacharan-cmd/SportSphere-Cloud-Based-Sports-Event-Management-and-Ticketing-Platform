/* ==========================================================================
   SportSphere — Frontend API Client & Interactive UI Utilities
   ========================================================================== */

const SportSphere = {
  async api(url, options = {}) {
    const config = {
      headers: {
        "Content-Type": "application/json",
        ...(options.headers || {}),
      },
      ...options,
    };
    if (config.body && typeof config.body !== "string") {
      config.body = JSON.stringify(config.body);
    }
    const response = await fetch(url, config);
    let data = {};
    try {
      data = await response.json();
    } catch {
      data = {};
    }
    if (!response.ok) {
      const err = new Error(data.error || `Request failed (${response.status})`);
      err.status = response.status;
      err.data = data;
      throw err;
    }
    return data;
  },

  toast(message, type = "success", duration = 4200) {
    let stack = document.getElementById("toast-stack");
    if (!stack) {
      stack = document.createElement("div");
      stack.id = "toast-stack";
      stack.className = "toast-stack";
      document.body.appendChild(stack);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    stack.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.25s ease";
      setTimeout(() => el.remove(), 260);
    }, duration);
  },

  esc(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  },

  currency(num) {
    const val = Number(num || 0);
    return `$${val.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  },

  formatDate(dateStr) {
    if (!dateStr) return "TBA";
    try {
      const d = new Date(`${dateStr}T00:00:00`);
      return d.toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", year: "numeric" });
    } catch {
      return dateStr;
    }
  },

  statusLabel(status) {
    return String(status || "").replace(/_/g, " ");
  },

  renderEventCard(ev) {
    const statusClass = `badge-${String(ev.status || "UPCOMING").toLowerCase()}`;
    const pct = Math.min(100, Math.max(0, Number(ev.occupancy_pct || 0)));
    const high = pct >= 80 ? "high" : "";
    const ctaText =
      ev.status === "SOLD_OUT"
        ? "Sold Out"
        : ev.status === "CANCELLED"
        ? "Cancelled"
        : "Book Tickets";

    return `
      <article class="event-card">
        <div class="event-media">
          <img src="${this.esc(ev.image_url || "/static/images/sport-football.svg")}" alt="${this.esc(ev.sport)} event banner" loading="lazy" />
          <div class="event-badges">
            <span class="badge badge-sport">${this.esc(ev.sport)}</span>
            <span class="badge ${statusClass}">${this.esc(this.statusLabel(ev.status))}</span>
          </div>
        </div>
        <div class="event-body">
          <h3 class="event-title">${this.esc(ev.title)}</h3>
          <div class="event-meta">
            <span>📍 ${this.esc(ev.venue_name)}, ${this.esc(ev.city)}</span>
            <span>📅 ${this.esc(this.formatDate(ev.event_date))} • ${this.esc(ev.event_time)}</span>
            <span>🎟️ ${this.esc(ev.available_seats)} seats left of ${this.esc(ev.total_capacity)}</span>
          </div>
          <div class="progress-wrap">
            <div class="progress-label">
              <span>Arena Occupancy</span>
              <span>${pct.toFixed(1)}%</span>
            </div>
            <div class="progress-bar">
              <div class="progress-fill ${high}" style="width: ${pct}%"></div>
            </div>
          </div>
          <div class="event-footer">
            <div class="price-tag">
              <small>Starting from</small>
              ${this.currency(ev.min_price)}
            </div>
            <a class="btn ${ev.status === "SOLD_OUT" || ev.status === "CANCELLED" ? "btn-outline" : "btn-primary"} btn-sm" href="/events/${encodeURIComponent(ev.event_id)}">
              ${ctaText}
            </a>
          </div>
        </div>
      </article>
    `;
  },

  /* Deterministic inline SVG QR-style pass graphic (zero external network calls) */
  generateQrSvg(codeText) {
    const size = 21;
    const seedStr = String(codeText || "SPORTSPHERE");
    let hash = 2166136261;
    for (let i = 0; i < seedStr.length; i++) {
      hash ^= seedStr.charCodeAt(i);
      hash = Math.imul(hash, 16777619);
    }
    const isFinder = (r, c) =>
      (r < 7 && c < 7) || (r < 7 && c >= size - 7) || (r >= size - 7 && c < 7);

    const finderVal = (r, c) => {
      const lr = r >= size - 7 ? r - (size - 7) : r;
      const lc = c >= size - 7 ? c - (size - 7) : c;
      if (lr === 0 || lr === 6 || lc === 0 || lc === 6) return true;
      if (lr >= 2 && lr <= 4 && lc >= 2 && lc <= 4) return true;
      return false;
    };

    let rects = "";
    for (let r = 0; r < size; r++) {
      for (let c = 0; c < size; c++) {
        let on = false;
        if (isFinder(r, c)) {
          on = finderVal(r, c);
        } else {
          hash ^= (r * 31 + c * 17) & 0xff;
          hash = Math.imul(hash, 16777619);
          on = ((hash >>> 0) % 100) < 48;
        }
        if (on) {
          rects += `<rect x="${c}" y="${r}" width="1" height="1" fill="#070b14"/>`;
        }
      }
    }
    return `<svg viewBox="0 0 ${size} ${size}" width="102" height="102" shape-rendering="crispEdges" role="img" aria-label="Ticket QR Pass ${this.esc(codeText)}">${rects}</svg>`;
  },

  async logout() {
    try {
      await this.api("/api/auth/logout", { method: "POST" });
      this.toast("Signed out successfully.", "info");
      setTimeout(() => (window.location.href = "/"), 300);
    } catch (err) {
      this.toast(err.message, "error");
    }
  },
};

document.addEventListener("DOMContentLoaded", () => {
  const toggle = document.getElementById("nav-toggle");
  const navbar = document.getElementById("navbar");
  if (toggle && navbar) {
    toggle.addEventListener("click", () => navbar.classList.toggle("open"));
  }
  const logoutBtn = document.getElementById("logout-btn");
  if (logoutBtn) {
    logoutBtn.addEventListener("click", () => SportSphere.logout());
  }
});
