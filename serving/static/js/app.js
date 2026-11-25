/* Dashboard Lakehouse Mitigasi Gempa NTT (Kelompok 2) — Lab SKJ Sub-Path Ready
 * Fitur:
 *  - Interactive sticky navbar (scrollspy, filter cepat wilayah/layer, theme & density toggle)
 *  - Modular integrated section boxes (Medallion, Gold Prioritas/Fasilitas/Bantuan, Quarantine, ACID _delta_log)
 *  - Leaflet.js Indonesia -> zoom-in NTT earthquake epicenters (zoom-dependent layer switching)
 *  - History Log Monitoring (Data & Storage updates + persistent SQLite Website Visits)
 */
(function () {
  "use strict";

  const state = {
    snapshot: null,
    historyData: null,
    map: null,
    tileLayer: null,
    layers: {
      nttBox: null,
      indonesiaClusters: null,
      indonesiaEvents: null,
      nttEvents: null,
      nttRegions: null,
    },
    filters: {
      wilayah: "",
      layerHighlight: "all",
      search: "",
      statusAkses: "semua",
      fasilitas: "semua",
      kebutuhan: "semua",
      sortBy: "skor_prioritas",
      prioView: "cards",
      qAlasan: "semua",
      qJenis: "semua",
      deltaTable: "",
      mapMinMag: 0,
      mapSource: "semua",
      showNttRegions: true,
      logType: "all",
      logSearch: "",
    },
  };

  const fmtInt = new Intl.NumberFormat("id-ID");
  const fmtDec = new Intl.NumberFormat("id-ID", { minimumFractionDigits: 0, maximumFractionDigits: 2 });

  const $ = (id) => document.getElementById(id);

  function escapeHtml(val) {
    return String(val ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function num(val, fallback = 0) {
    const n = Number(val);
    return Number.isFinite(n) ? n : fallback;
  }

  function formatNumber(val) {
    if (val === null || val === undefined || val === "") return "—";
    const n = Number(val);
    return Number.isFinite(n) ? fmtInt.format(Math.round(n)) : "—";
  }

  function formatDecimal(val) {
    if (val === null || val === undefined || val === "") return "—";
    const n = Number(val);
    return Number.isFinite(n) ? fmtDec.format(n) : "—";
  }

  function formatTimestamp(ts) {
    if (!ts) return "—";
    const d = new Date(ts);
    if (Number.isNaN(d.getTime())) return String(ts);
    return d.toLocaleString("id-ID", {
      day: "2-digit",
      month: "short",
      year: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  }

  function initPreferences() {
    const params = new URLSearchParams(window.location.search);
    if (params.get("embed") === "1" || params.get("embed") === "true") {
      document.body.classList.add("embed-mode");
    }
    try {
      const savedTheme = localStorage.getItem("pabd_kel2_theme");
      if (savedTheme === "dark") {
        document.documentElement.setAttribute("data-theme", "dark");
        $("btn-theme-toggle").textContent = "Terang";
      }
      const savedDensity = localStorage.getItem("pabd_kel2_density");
      if (savedDensity === "compact") {
        document.body.classList.add("density-compact");
        $("btn-density-toggle").classList.add("active");
        $("btn-density-toggle").textContent = "Normal";
      }
    } catch (_e) {
      // Abaikan jika storage dibatasi di iframe sandbox
    }
  }

  async function fetchSnapshot(forceRefresh = false) {
    const params = new URLSearchParams(window.location.search);
    const forceStatic = params.get("mode") === "static";
    const apiUrl = forceRefresh ? "./api/snapshot?refresh=true" : "./api/snapshot";

    if (!forceStatic) {
      try {
        const res = await fetch(apiUrl, { headers: { Accept: "application/json" } });
        if (res.ok) return await res.json();
      } catch (_err) {
        // Fallback ke snapshot JSON statis
      }
    }

    const staticRes = await fetch("./data/snapshot.json", { headers: { Accept: "application/json" } });
    if (!staticRes.ok) {
      throw new Error("Endpoint ./api/snapshot maupun ./data/snapshot.json tidak tersedia.");
    }
    const data = await staticRes.json();
    data.meta = Object.assign({}, data.meta || {}, {
      data_source: "static_json",
      data_source_label: "Pure Static Site (snapshot.json)",
    });
    const docsLink = $("link-api-docs");
    if (docsLink) docsLink.classList.add("hidden");
    return data;
  }

  async function fetchHistoryLogs() {
    const params = new URLSearchParams({
      log_type: state.filters.logType,
      limit: "100",
    });
    if (state.filters.logSearch.trim()) {
      params.set("search", state.filters.logSearch.trim());
    }
    try {
      const res = await fetch("./api/history/logs?" + params.toString(), {
        headers: { Accept: "application/json" },
      });
      if (res.ok) {
        state.historyData = await res.json();
        renderHistorySection();
        return;
      }
    } catch (_err) {
      // Mode static site tanpa backend
    }
    // Fallback static mode: tampilkan data_logs dari snapshot saja
    const dataLogs = (state.snapshot && state.snapshot.data_logs) || [];
    state.historyData = {
      summary: {
        total_visits: 0,
        visits_24h: 0,
        unique_clients: 0,
        last_visit_at: null,
        total_data_updates: dataLogs.length,
        last_data_update_at: dataLogs[0] ? dataLogs[0].timestamp : null,
        data_source: "static_json",
      },
      data_logs: dataLogs,
      visit_logs: [],
      combined_logs: state.filters.logType === "visit" ? [] : dataLogs,
    };
    renderHistorySection();
  }

  function trackSectionView(sectionName) {
    try {
      fetch("./api/history/visit", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          section: sectionName,
          path: window.location.pathname + "#" + sectionName,
        }),
        keepalive: true,
      }).catch(() => {});
    } catch (_e) {
      // Abaikan bila offline/static
    }
  }

  // =========================================================================
  // RENDER HEADER, OVERVIEW & MEDALLION SECTION BOXES
  // =========================================================================
  function renderHeaderMeta(meta) {
    const badge = $("source-badge");
    const src = meta.data_source || "unknown";
    badge.textContent =
      src === "delta"
        ? "Delta Lake Live"
        : src === "snapshot"
        ? "Snapshot JSON"
        : src === "static_json"
        ? "Static Site"
        : "Fallback bukti/";
    badge.title = meta.data_source_label || src;
    badge.classList.remove("is-fallback", "is-snapshot");
    if (src === "bukti") badge.classList.add("is-fallback");
    else if (src === "snapshot" || src === "static_json") badge.classList.add("is-snapshot");

    const partialBanner = $("partial-banner");
    if (meta.partial && meta.partial_notice) {
      $("partial-banner-text").textContent = meta.partial_notice;
      partialBanner.classList.remove("hidden");
    } else {
      partialBanner.classList.add("hidden");
    }

    if (meta.disclaimer) $("disclaimer-text").textContent = meta.disclaimer;
    if (meta.generated_at) $("footer-timestamp").textContent = "Diperbarui: " + formatTimestamp(meta.generated_at);
  }

  function renderOverview(overview) {
    const kpis = overview.kpis || {};
    const med = overview.medallion || {};

    $("kpi-top-wilayah").textContent = kpis.top_wilayah || "—";
    $("kpi-top-skor").textContent =
      kpis.top_skor !== null && kpis.top_skor !== undefined
        ? "Skor prioritas: " + formatDecimal(kpis.top_skor)
        : "Skor: —";
    $("kpi-jiwa").textContent = formatNumber(kpis.total_jiwa_terdampak);
    $("kpi-jalan-putus").textContent = formatNumber(kpis.total_jalan_putus);
    $("kpi-gempa").textContent = formatNumber(kpis.gempa_ntt_jendela);
    $("kpi-jendela-label").textContent =
      (kpis.jendela_hari || 30) + " hari · total NTT: " + formatNumber(med.gempa_ntt_total);
    $("kpi-revisi").textContent = formatNumber(kpis.revisi_merge_diterapkan);
    $("kpi-edge-aktif").textContent = "Dari " + formatNumber(kpis.laporan_edge_aktif) + " laporan aktif";
    $("kpi-quarantine").textContent = formatNumber(kpis.total_quarantine);

    const lulus = Boolean(med.verifikasi_m3_lulus);
    const gateText = lulus ? "Gerbang M3: LULUS" : "Gerbang M3: PERLU CEK";
    $("gate-m3-chip").textContent = gateText;
    $("gate-m3-chip").classList.toggle("failed", !lulus);
    if ($("hero-gate-pill")) $("hero-gate-pill").textContent = gateText;

    const layers = med.layers || {};
    const order = ["bronze", "silver", "quarantine", "gold"];
    const hl = state.filters.layerHighlight;

    $("medallion-flow").innerHTML = order
      .map((key) => {
        const layer = layers[key];
        if (!layer) return "";
        const isHl = hl !== "all" && hl === key;
        const isDim = hl !== "all" && hl !== key;
        const rowsHtml = (layer.tables || [])
          .map(
            (t) =>
              `<li><span class="tbl-name" title="${escapeHtml(t.name)}">${escapeHtml(
                t.name
              )}</span><span class="tbl-rows">${formatNumber(t.rows)}</span></li>`
          )
          .join("");
        return `
          <article class="layer-box ${isHl ? "is-highlighted" : ""} ${isDim ? "is-dimmed" : ""}" data-layer="${key}">
            <div class="layer-top">
              <span class="layer-tag">${escapeHtml(key)}</span>
              <span class="layer-total">${formatNumber(layer.total_rows)} baris</span>
            </div>
            <strong>${escapeHtml(layer.label)}</strong>
            <p class="layer-desc">${escapeHtml(layer.description)}</p>
            <ul class="layer-table-list">${rowsHtml}</ul>
          </article>
        `;
      })
      .join("");
  }

  // =========================================================================
  // LEAFLET.JS MAP: INDONESIA OVERVIEW -> ZOOM-IN NTT EPICENTERS
  // =========================================================================
  function getTileUrlForTheme() {
    // OpenStreetMap tile publik gratis tanpa API key; mode gelap diatur lewat CSS filter pada tile pane
    return "https://tile.openstreetmap.org/{z}/{x}/{y}.png";
  }

  function magColor(m) {
    if (m >= 5.0) return "#dc2626";
    if (m >= 4.0) return "#f97316";
    return "#eab308";
  }

  function magRadius(m) {
    return Math.max(5, Math.min(16, (m - 1.8) * 3.1));
  }

  function initMapOnce() {
    if (state.map || !window.L) return;
    const geo = (state.snapshot && state.snapshot.geospatial) || {};
    const center = geo.indonesia_center || [-2.5, 118.0];
    const zoom = geo.indonesia_zoom || 5;

    state.map = window.L.map("earthquake-map", {
      center,
      zoom,
      minZoom: 4,
      maxZoom: 14,
      scrollWheelZoom: true,
    });

    state.tileLayer = window.L.tileLayer(getTileUrlForTheme(), {
      attribution: "&copy; OpenStreetMap contributors · Data Gempa BMKG &amp; USGS",
      maxZoom: 18,
    }).addTo(state.map);

    state.layers.nttBox = window.L.layerGroup().addTo(state.map);
    state.layers.indonesiaClusters = window.L.layerGroup().addTo(state.map);
    state.layers.indonesiaEvents = window.L.layerGroup().addTo(state.map);
    state.layers.nttEvents = window.L.layerGroup().addTo(state.map);
    state.layers.nttRegions = window.L.layerGroup().addTo(state.map);

    state.map.on("zoomend moveend", updateMapZoomLayers);
  }

  function updateMapThemeTiles() {
    if (!state.map || !state.tileLayer) return;
    state.tileLayer.setUrl(getTileUrlForTheme());
  }

  function renderMapData() {
    initMapOnce();
    if (!state.map || !window.L) return;

    const geo = (state.snapshot && state.snapshot.geospatial) || {};
    const bounds = geo.ntt_bounds || [[-11.5, 118.0], [-7.5, 126.0]];

    // 1) Highlight bounding box wilayah studi kasus NTT
    state.layers.nttBox.clearLayers();
    const rect = window.L.rectangle(bounds, {
      color: "#ea580c",
      weight: 2.2,
      dashArray: "7 5",
      fillColor: "#f59e0b",
      fillOpacity: 0.1,
    });
    rect.bindTooltip("Wilayah Studi Kasus: Nusa Tenggara Timur (NTT)", {
      direction: "top",
      sticky: true,
    });
    rect.addTo(state.layers.nttBox);

    // 2) Klaster makro Indonesia (mode zoom-out < 7)
    state.layers.indonesiaClusters.clearLayers();
    (geo.indonesia_clusters || []).forEach((cl) => {
      const isFocus = Boolean(cl.is_focus);
      const size = isFocus ? 64 : 46;
      const countText = formatNumber(cl.count);
      const subText = isFocus ? "NTT Fokus" : cl.max_mag ? "M" + cl.max_mag : "ID";
      const icon = window.L.divIcon({
        className: "",
        iconSize: [size, size],
        iconAnchor: [size / 2, size / 2],
        html: `<div class="cluster-marker ${isFocus ? "cluster-ntt" : "cluster-regional"}" style="width:${size}px;height:${size}px;">
                 <span>${escapeHtml(countText)}</span>
                 <small>${escapeHtml(subText)}</small>
               </div>`,
      });
      const marker = window.L.marker([cl.lat, cl.lon], { icon });
      if (isFocus) {
        marker.bindTooltip("Klik untuk zoom-in ke titik gempa NTT", { direction: "top" });
        marker.on("click", () => focusMapToNtt());
      } else {
        marker.bindPopup(
          `<div class="eq-popup"><h4>${escapeHtml(cl.label)}</h4>
           <div class="eq-popup-grid">
             <span>Event terpantau</span><strong>${formatNumber(cl.count)}</strong>
             <span>Magnitudo maks</span><strong>${cl.max_mag ? "M " + cl.max_mag : "—"}</strong>
           </div></div>`
        );
      }
      marker.addTo(state.layers.indonesiaClusters);
    });

    // 3) Filter titik gempa berdasarkan magnitudo & sumber
    const minMag = state.filters.mapMinMag;
    const srcF = state.filters.mapSource;
    const keepEvent = (ev) => {
      if (num(ev.magnitudo) < minMag) return false;
      if (srcF !== "semua" && String(ev.sumber || "").toUpperCase() !== srcF.toUpperCase()) return false;
      return true;
    };

    const nttEvents = (geo.ntt_events || []).filter(keepEvent);
    const idEvents = (geo.indonesia_events || []).filter(keepEvent);

    // 4) Titik gempa luar NTT (ringkas, muncul lembut di zoom Indonesia)
    state.layers.indonesiaEvents.clearLayers();
    idEvents.forEach((ev) => {
      const m = num(ev.magnitudo);
      const c = window.L.circleMarker([ev.lat, ev.lon], {
        radius: Math.max(3.5, magRadius(m) * 0.65),
        color: "#ffffff",
        weight: 1,
        fillColor: magColor(m),
        fillOpacity: 0.62,
      });
      c.bindPopup(buildEarthquakePopup(ev));
      c.addTo(state.layers.indonesiaEvents);
    });

    // 5) Titik pusat gempa NTT (detail, aktif otomatis saat zoom >= 7)
    state.layers.nttEvents.clearLayers();
    nttEvents.forEach((ev) => {
      const m = num(ev.magnitudo);
      const c = window.L.circleMarker([ev.lat, ev.lon], {
        radius: magRadius(m),
        color: "#ffffff",
        weight: 1.5,
        fillColor: magColor(m),
        fillOpacity: 0.85,
      });
      c.bindPopup(buildEarthquakePopup(ev));
      c.addTo(state.layers.nttEvents);
    });

    // 6) Penanda pusat 22 Kab/Kota NTT
    state.layers.nttRegions.clearLayers();
    (geo.ntt_regions || []).forEach((reg) => {
      if (reg.lat === null || reg.lon === null || reg.lat === undefined || reg.lon === undefined) return;
      const isSelected =
        state.filters.wilayah &&
        String(reg.nama_wilayah || "").toLowerCase() === state.filters.wilayah.toLowerCase();
      const pin = window.L.circleMarker([reg.lat, reg.lon], {
        radius: isSelected ? 8 : 5,
        color: "#ffffff",
        weight: 2,
        fillColor: isSelected ? "#0ea5e9" : "#0f4c81",
        fillOpacity: 0.95,
      });
      pin.bindPopup(
        `<div class="eq-popup">
           <h4>${escapeHtml(reg.nama_wilayah)} (${escapeHtml(reg.wilayah_id)})</h4>
           <div class="eq-popup-grid">
             <span>Skor Prioritas</span><strong>${reg.skor_prioritas !== null && reg.skor_prioritas !== undefined ? formatDecimal(reg.skor_prioritas) : "—"}</strong>
             <span>Jalan Putus</span><strong>${formatNumber(reg.jalan_putus)}</strong>
             <span>Jiwa Terdampak</span><strong>${formatNumber(reg.jiwa_terdampak)}</strong>
             <span>Gempa (30h)</span><strong>${formatNumber(reg.jumlah_gempa)}</strong>
           </div>
         </div>`
      );
      pin.addTo(state.layers.nttRegions);
    });

    const summary = geo.summary || {};
    $("map-stats-inline").textContent =
      `Sumber: ${summary.source_label || "—"} · Titik NTT: ${formatNumber(nttEvents.length)} · ` +
      `Indonesia luar NTT: ${formatNumber(idEvents.length)} · Total historis NTT: ${formatNumber(summary.ntt_total)}`;

    updateMapZoomLayers();
  }

  function buildEarthquakePopup(ev) {
    return `
      <div class="eq-popup">
        <h4>M ${formatDecimal(ev.magnitudo)} · ${escapeHtml(ev.sumber || "Gempa")}</h4>
        <div class="eq-popup-grid">
          <span>Lokasi</span><strong>${escapeHtml(ev.wilayah_teks || "—")}</strong>
          <span>Kedalaman</span><strong>${ev.kedalaman_km !== null && ev.kedalaman_km !== undefined ? formatDecimal(ev.kedalaman_km) + " km" : "—"}</strong>
          <span>Koordinat</span><strong>${formatDecimal(ev.lat)}, ${formatDecimal(ev.lon)}</strong>
          <span>Waktu</span><strong>${escapeHtml(formatTimestamp(ev.waktu_utc))}</strong>
        </div>
      </div>
    `;
  }

  function updateMapZoomLayers() {
    if (!state.map) return;
    const geo = (state.snapshot && state.snapshot.geospatial) || {};
    const threshold = geo.zoom_threshold_ntt || 7;
    const z = state.map.getZoom();
    const isDetailNtt = z >= threshold;

    const badge = $("map-zoom-badge");
    badge.textContent = isDetailNtt
      ? `Zoom ${z} · Mode Detail Pusat Gempa NTT`
      : `Zoom ${z} · Mode Ringkasan Indonesia`;
    badge.classList.toggle("is-ntt", isDetailNtt);

    const hint = $("map-hint-overlay");
    if (hint) {
      hint.innerHTML = isDetailNtt
        ? "Mode <strong>Detail NTT</strong> aktif — klik lingkaran titik pusat gempa untuk melihat lokasi, magnitudo, kedalaman, dan waktu kejadian."
        : "Perbesar peta (Zoom ≥ 7) atau klik <strong>Fokus ke NTT</strong> untuk membuka sebaran titik pusat gempa NTT.";
    }

    if (isDetailNtt) {
      if (state.map.hasLayer(state.layers.indonesiaClusters)) state.map.removeLayer(state.layers.indonesiaClusters);
      if (!state.map.hasLayer(state.layers.nttEvents)) state.layers.nttEvents.addTo(state.map);
      if (state.filters.showNttRegions) {
        if (!state.map.hasLayer(state.layers.nttRegions)) state.layers.nttRegions.addTo(state.map);
      } else if (state.map.hasLayer(state.layers.nttRegions)) {
        state.map.removeLayer(state.layers.nttRegions);
      }
    } else {
      if (!state.map.hasLayer(state.layers.indonesiaClusters)) state.layers.indonesiaClusters.addTo(state.map);
      if (state.map.hasLayer(state.layers.nttEvents)) state.map.removeLayer(state.layers.nttEvents);
      if (state.map.hasLayer(state.layers.nttRegions)) state.map.removeLayer(state.layers.nttRegions);
    }
  }

  function focusMapToNtt(lat, lon) {
    if (!state.map) return;
    const geo = (state.snapshot && state.snapshot.geospatial) || {};
    if (typeof lat === "number" && typeof lon === "number") {
      state.map.flyTo([lat, lon], 10, { duration: 0.7 });
    } else {
      const center = geo.ntt_center || [-9.15, 122.1];
      const zoom = geo.ntt_zoom || 8;
      state.map.flyTo(center, zoom, { duration: 0.7 });
    }
    trackSectionView("peta-fokus-ntt");
  }

  function focusMapToIndonesia() {
    if (!state.map) return;
    const geo = (state.snapshot && state.snapshot.geospatial) || {};
    state.map.flyTo(geo.indonesia_center || [-2.5, 118.0], geo.indonesia_zoom || 5, { duration: 0.7 });
  }

  // =========================================================================
  // FILTER OPTIONS & GOLD MODULAR SECTION BOXES
  // =========================================================================
  function populateFilterOptions(snapshot) {
    const gold = snapshot.gold || {};
    const silver = snapshot.silver || {};

    const wilayahSet = new Set();
    (gold.prioritas_area || []).forEach((r) => r.nama_wilayah && wilayahSet.add(r.nama_wilayah));
    (gold.status_akses_fasilitas || []).forEach((r) => r.nama_wilayah && wilayahSet.add(r.nama_wilayah));

    const sortedWilayah = Array.from(wilayahSet).sort((a, b) => a.localeCompare(b, "id"));
    const optionsHtml =
      '<option value="">Semua Wilayah NTT</option>' +
      sortedWilayah.map((w) => `<option value="${escapeHtml(w)}">${escapeHtml(w)}</option>`).join("");

    [$("filter-wilayah"), $("nav-wilayah-filter")].forEach((sel) => {
      if (!sel) return;
      sel.innerHTML = optionsHtml;
      if (wilayahSet.has(state.filters.wilayah)) sel.value = state.filters.wilayah;
    });

    const fasSet = new Set((gold.status_akses_fasilitas || []).map((r) => r.jenis_fasilitas).filter(Boolean));
    $("filter-fasilitas").innerHTML =
      '<option value="semua">Semua Fasilitas</option>' +
      Array.from(fasSet).sort().map((f) => `<option value="${escapeHtml(f)}">${escapeHtml(f)}</option>`).join("");

    const kebSet = new Set((gold.rekap_bantuan || []).map((r) => r.kebutuhan_utama).filter(Boolean));
    $("filter-kebutuhan").innerHTML =
      '<option value="semua">Semua Kebutuhan</option>' +
      Array.from(kebSet).sort().map((k) => `<option value="${escapeHtml(k)}">${escapeHtml(k)}</option>`).join("");

    const qSummary = silver.quarantine_summary || [];
    const alasanSet = new Set(qSummary.map((r) => r.alasan).filter(Boolean));
    const jenisSet = new Set(qSummary.map((r) => r.jenis_record).filter(Boolean));
    $("filter-q-alasan").innerHTML =
      '<option value="semua">Semua Alasan</option>' +
      Array.from(alasanSet).sort().map((a) => `<option value="${escapeHtml(a)}">${escapeHtml(a)}</option>`).join("");
    $("filter-q-jenis").innerHTML =
      '<option value="semua">Semua Jenis Record</option>' +
      Array.from(jenisSet).sort().map((j) => `<option value="${escapeHtml(j)}">${escapeHtml(j)}</option>`).join("");

    const deltaTables = Object.keys((snapshot.delta_log && snapshot.delta_log.tables) || {});
    const deltaSel = $("select-delta-table");
    deltaSel.innerHTML = deltaTables.map((t) => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`).join("");
    const defTable = (snapshot.delta_log && snapshot.delta_log.default_table) || deltaTables[0] || "";
    if (defTable) {
      deltaSel.value = defTable;
      state.filters.deltaTable = defTable;
    }
  }

  function matchWilayah(row) {
    const w = state.filters.wilayah.trim().toLowerCase();
    const s = state.filters.search.trim().toLowerCase();
    const nama = String(row.nama_wilayah || "").toLowerCase();
    const kode = String(row.wilayah_id || "").toLowerCase();
    if (w && nama !== w) return false;
    if (s && !nama.includes(s) && !kode.includes(s)) return false;
    return true;
  }

  function findRegionCoords(namaWilayah) {
    const regs = (state.snapshot && state.snapshot.geospatial && state.snapshot.geospatial.ntt_regions) || [];
    return regs.find((r) => String(r.nama_wilayah || "").toLowerCase() === String(namaWilayah || "").toLowerCase());
  }

  function renderGoldSection() {
    const gold = (state.snapshot && state.snapshot.gold) || {};
    const statusF = state.filters.statusAkses;

    let prioritas = (gold.prioritas_area || []).filter((r) => {
      if (!matchWilayah(r)) return false;
      const putus = num(r.jalan_putus);
      const terbatas = num(r.jalan_terbatas);
      if (statusF === "putus" && putus <= 0) return false;
      if (statusF === "terbatas" && terbatas <= 0) return false;
      if (statusF === "lancar" && putus > 0) return false;
      return true;
    });

    const sortBy = state.filters.sortBy;
    prioritas = prioritas.slice().sort((a, b) => {
      if (sortBy === "nama_wilayah") {
        return String(a.nama_wilayah || "").localeCompare(String(b.nama_wilayah || ""), "id");
      }
      return num(b[sortBy]) - num(a[sortBy]);
    });

    const akses = (gold.status_akses_fasilitas || []).filter((r) => {
      if (!matchWilayah(r)) return false;
      if (state.filters.fasilitas !== "semua" && r.jenis_fasilitas !== state.filters.fasilitas) return false;
      if (statusF !== "semua" && num(r["akses_" + statusF]) <= 0) return false;
      return true;
    });

    const bantuan = (gold.rekap_bantuan || []).filter((r) => {
      if (!matchWilayah(r)) return false;
      if (state.filters.kebutuhan !== "semua" && r.kebutuhan_utama !== state.filters.kebutuhan) return false;
      return true;
    });

    $("count-prioritas").textContent = prioritas.length + " wilayah";
    $("count-akses").textContent = akses.length + " baris";
    $("count-bantuan").textContent = bantuan.length + " baris";

    const activeF = [];
    if (state.filters.wilayah) activeF.push("Wilayah: " + state.filters.wilayah);
    if (state.filters.search) activeF.push('Cari: "' + state.filters.search + '"');
    if (statusF !== "semua") activeF.push("Akses: " + statusF);
    if (state.filters.fasilitas !== "semua") activeF.push("Fasilitas: " + state.filters.fasilitas);
    if (state.filters.kebutuhan !== "semua") activeF.push("Bantuan: " + state.filters.kebutuhan);
    $("gold-filter-summary").textContent = activeF.length ? "Filter aktif: " + activeF.join(" · ") : "Menampilkan semua data Gold";

    // Box 1: Priority Visual Cards + Table
    const maxSkor = Math.max(1, ...prioritas.map((r) => num(r.skor_prioritas)));
    const meterList = $("priority-meter-list");
    if (prioritas.length === 0) {
      meterList.innerHTML = '<div class="empty-box">Tidak ada wilayah yang cocok dengan filter saat ini.</div>';
    } else {
      meterList.innerHTML = prioritas
        .slice(0, 10)
        .map((r, i) => {
          const skor = num(r.skor_prioritas);
          const pct = Math.min(100, Math.round((skor / maxSkor) * 100));
          const barColor = skor >= 150 ? "#dc2626" : skor >= 130 ? "#ea580c" : skor >= 100 ? "#d97706" : "#0f4c81";
          const putus = num(r.jalan_putus);
          return `
            <div class="prio-item">
              <div class="prio-item-top">
                <div class="prio-title">
                  <span class="rank-badge">${i + 1}</span>
                  <strong>${escapeHtml(r.nama_wilayah)}</strong>
                  ${putus > 0 ? `<span class="cell-badge danger">${formatNumber(putus)} putus</span>` : '<span class="cell-badge ok">Akses aman</span>'}
                </div>
                <span class="prio-score-pill">${formatDecimal(skor)}</span>
              </div>
              <div class="meter-track">
                <div class="meter-fill" style="width:${pct}%;background:${barColor};"></div>
              </div>
              <div class="prio-item-meta">
                <div class="prio-chips">
                  <span class="mini-chip">Jiwa: <strong>${formatNumber(r.jiwa_terdampak)}</strong></span>
                  <span class="mini-chip">Gempa: <strong>${formatNumber(r.jumlah_gempa)}</strong></span>
                  <span class="mini-chip">Mag Maks: <strong>${r.mag_maks !== null && r.mag_maks !== undefined ? formatDecimal(r.mag_maks) : "—"}</strong></span>
                </div>
                <button type="button" class="locate-btn" data-locate-wilayah="${escapeHtml(r.nama_wilayah)}">Lihat di Peta</button>
              </div>
            </div>
          `;
        })
        .join("");
    }

    $("tbody-prioritas").innerHTML = prioritas.length
      ? prioritas
          .map(
            (r, i) => `
            <tr>
              <td>${i + 1}</td>
              <td><strong>${escapeHtml(r.nama_wilayah)}</strong></td>
              <td class="num">${formatNumber(r.jumlah_gempa)}</td>
              <td class="num">${r.mag_maks !== null && r.mag_maks !== undefined ? formatDecimal(r.mag_maks) : "—"}</td>
              <td class="num"><span class="cell-badge ${num(r.jalan_putus) >= 2 ? "danger" : num(r.jalan_putus) === 1 ? "warn" : "ok"}">${formatNumber(r.jalan_putus)}</span></td>
              <td class="num">${formatNumber(r.jiwa_terdampak)}</td>
              <td class="num"><strong>${formatDecimal(r.skor_prioritas)}</strong></td>
              <td><button type="button" class="locate-btn" data-locate-wilayah="${escapeHtml(r.nama_wilayah)}">Peta</button></td>
            </tr>
          `
          )
          .join("")
      : '<tr><td colspan="8">Tidak ada data prioritas untuk filter saat ini.</td></tr>';

    // Bind locate buttons
    document.querySelectorAll("[data-locate-wilayah]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const name = btn.getAttribute("data-locate-wilayah");
        const reg = findRegionCoords(name);
        $("sec-map").scrollIntoView({ behavior: "smooth" });
        if (reg && typeof reg.lat === "number" && typeof reg.lon === "number") {
          setTimeout(() => focusMapToNtt(reg.lat, reg.lon), 250);
        } else {
          setTimeout(() => focusMapToNtt(), 250);
        }
      });
    });

    // Box 2: Segmented Facility Bars
    const facBox = $("facility-meter-list");
    if (akses.length === 0) {
      facBox.innerHTML =
        '<div class="empty-box">Data detail per-fasilitas (77 baris) tersedia penuh saat volume Delta Lake aktif atau snapshot JSON diekspor.</div>';
      $("tbody-akses").innerHTML = '<tr><td colspan="5">Belum ada detail akses fasilitas pada mode fallback ringkasan.</td></tr>';
    } else {
      const agg = {};
      akses.forEach((r) => {
        const k = r.jenis_fasilitas || "lainnya";
        if (!agg[k]) agg[k] = { putus: 0, terbatas: 0, lancar: 0, total: 0 };
        agg[k].putus += num(r.akses_putus);
        agg[k].terbatas += num(r.akses_terbatas);
        agg[k].lancar += num(r.akses_lancar);
        agg[k].total += num(r.jumlah_fasilitas) || num(r.akses_putus) + num(r.akses_terbatas) + num(r.akses_lancar);
      });
      facBox.innerHTML = Object.keys(agg)
        .sort()
        .map((k) => {
          const it = agg[k];
          const tot = Math.max(1, it.putus + it.terbatas + it.lancar);
          const p1 = (it.putus / tot) * 100;
          const p2 = (it.terbatas / tot) * 100;
          const p3 = (it.lancar / tot) * 100;
          return `
            <div class="facility-row">
              <div class="facility-row-head">
                <span style="text-transform:capitalize;">${escapeHtml(k)}</span>
                <span>${formatNumber(it.total)} titik</span>
              </div>
              <div class="seg-track">
                <div class="seg-putus" style="width:${p1.toFixed(1)}%" title="Putus: ${it.putus}"></div>
                <div class="seg-terbatas" style="width:${p2.toFixed(1)}%" title="Terbatas: ${it.terbatas}"></div>
                <div class="seg-lancar" style="width:${p3.toFixed(1)}%" title="Lancar: ${it.lancar}"></div>
              </div>
              <div class="facility-row-foot">
                <span>Putus: <strong>${formatNumber(it.putus)}</strong></span>
                <span>Terbatas: <strong>${formatNumber(it.terbatas)}</strong></span>
                <span>Lancar: <strong>${formatNumber(it.lancar)}</strong></span>
              </div>
            </div>
          `;
        })
        .join("");

      $("tbody-akses").innerHTML = akses
        .map(
          (r) => `
          <tr>
            <td><strong>${escapeHtml(r.nama_wilayah || r.wilayah_id)}</strong></td>
            <td>${escapeHtml(r.jenis_fasilitas)}</td>
            <td class="num"><span class="cell-badge ${num(r.akses_putus) > 0 ? "danger" : "neutral"}">${formatNumber(r.akses_putus)}</span></td>
            <td class="num"><span class="cell-badge ${num(r.akses_terbatas) > 0 ? "warn" : "neutral"}">${formatNumber(r.akses_terbatas)}</span></td>
            <td class="num"><span class="cell-badge ${num(r.akses_lancar) > 0 ? "ok" : "neutral"}">${formatNumber(r.akses_lancar)}</span></td>
          </tr>
        `
        )
        .join("");
    }

    // Box 3: Aid Proportion Cards
    const aidBox = $("aid-box-grid");
    if (bantuan.length === 0) {
      aidBox.innerHTML =
        '<div class="empty-box" style="grid-column:1/-1;">Data rekap kebutuhan bantuan (72 baris) tersedia penuh saat Delta Lake aktif atau snapshot JSON diekspor.</div>';
      $("tbody-bantuan").innerHTML = '<tr><td colspan="4">Belum ada detail rekap bantuan pada mode fallback ringkasan.</td></tr>';
    } else {
      const aggB = {};
      let sumJiwa = 0;
      bantuan.forEach((r) => {
        const k = r.kebutuhan_utama || "lainnya";
        if (!aggB[k]) aggB[k] = { jiwa: 0, laporan: 0 };
        aggB[k].jiwa += num(r.jiwa_terdampak);
        aggB[k].laporan += num(r.jumlah_laporan);
        sumJiwa += num(r.jiwa_terdampak);
      });
      const sortedNeed = Object.keys(aggB).sort((a, b) => aggB[b].jiwa - aggB[a].jiwa);
      const palette = ["#0f4c81", "#d97706", "#059669", "#dc2626", "#6366f1"];
      aidBox.innerHTML = sortedNeed
        .map((k, idx) => {
          const pct = sumJiwa > 0 ? Math.round((aggB[k].jiwa / sumJiwa) * 100) : 0;
          return `
            <div class="aid-card">
              <div class="aid-card-top">
                <span class="aid-name">${escapeHtml(k)}</span>
                <span class="aid-pct">${pct}%</span>
              </div>
              <div class="aid-val">${formatNumber(aggB[k].jiwa)} jiwa</div>
              <div class="meter-track" style="margin-bottom:5px;">
                <div class="meter-fill" style="width:${pct}%;background:${palette[idx % palette.length]};"></div>
              </div>
              <div class="aid-sub">${formatNumber(aggB[k].laporan)} laporan lapangan</div>
            </div>
          `;
        })
        .join("");

      $("tbody-bantuan").innerHTML = bantuan
        .map(
          (r) => `
          <tr>
            <td><strong>${escapeHtml(r.nama_wilayah || r.wilayah_id)}</strong></td>
            <td>${escapeHtml(r.kebutuhan_utama)}</td>
            <td class="num">${formatNumber(r.jumlah_laporan)}</td>
            <td class="num"><strong>${formatNumber(r.jiwa_terdampak)}</strong></td>
          </tr>
        `
        )
        .join("");
    }
  }

  // =========================================================================
  // SECTION 4: QUARANTINE, DELTA LOG & EXPERIMENTS
  // =========================================================================
  function renderQuarantineSection() {
    const silver = (state.snapshot && state.snapshot.silver) || {};
    const qAlasan = state.filters.qAlasan;
    const qJenis = state.filters.qJenis;

    const summary = (silver.quarantine_summary || []).filter(
      (s) => (qAlasan === "semua" || s.alasan === qAlasan) && (qJenis === "semua" || s.jenis_record === qJenis)
    );
    const rows = (silver.quarantine_rows || []).filter(
      (r) => (qAlasan === "semua" || r.alasan === qAlasan) && (qJenis === "semua" || r.jenis_record === qJenis)
    );

    const totalQ = summary.reduce((acc, s) => acc + num(s.jumlah), 0);
    $("count-quarantine").textContent = formatNumber(totalQ) + " record";

    const byReason = {};
    summary.forEach((s) => {
      byReason[s.alasan] = (byReason[s.alasan] || 0) + num(s.jumlah);
    });
    const reasons = Object.keys(byReason).sort((a, b) => byReason[b] - byReason[a]);
    const maxCnt = Math.max(1, ...reasons.map((r) => byReason[r]));

    const meterEl = $("quarantine-meter-list");
    meterEl.innerHTML = reasons.length
      ? reasons
          .map((alasan) => {
            const cnt = byReason[alasan];
            const pct = Math.round((cnt / maxCnt) * 100);
            return `
              <div class="reason-row" data-pick-alasan="${escapeHtml(alasan)}" title="Klik untuk filter alasan ini">
                <div class="reason-head">
                  <code>${escapeHtml(alasan)}</code>
                  <strong>${formatNumber(cnt)} record</strong>
                </div>
                <div class="meter-track">
                  <div class="meter-fill" style="width:${pct}%;background:#dc2626;"></div>
                </div>
              </div>
            `;
          })
          .join("")
      : '<div class="empty-box">Tidak ada data quarantine untuk filter saat ini.</div>';

    meterEl.querySelectorAll("[data-pick-alasan]").forEach((el) => {
      el.addEventListener("click", () => {
        const picked = el.getAttribute("data-pick-alasan");
        state.filters.qAlasan = state.filters.qAlasan === picked ? "semua" : picked;
        $("filter-q-alasan").value = state.filters.qAlasan;
        renderQuarantineSection();
      });
    });

    const tbody = $("tbody-quarantine");
    if (rows.length > 0) {
      tbody.innerHTML = rows
        .slice(0, 100)
        .map(
          (r) => `
          <tr>
            <td><span class="cell-badge neutral">${escapeHtml(r.jenis_record)}</span></td>
            <td><code>${escapeHtml(r.record_id)}</code></td>
            <td><span class="cell-badge danger">${escapeHtml(r.alasan)}</span></td>
            <td>${escapeHtml(r.sumber)}</td>
            <td class="payload-cell">${escapeHtml(r.payload_ringkas)}</td>
          </tr>
        `
        )
        .join("");
    } else if (summary.length > 0) {
      tbody.innerHTML = summary
        .map(
          (s) => `
          <tr>
            <td><span class="cell-badge neutral">${escapeHtml(s.jenis_record)}</span></td>
            <td><em>Agregat bukti/</em></td>
            <td><span class="cell-badge danger">${escapeHtml(s.alasan)}</span></td>
            <td>${escapeHtml(s.sumber_catatan || "bukti/")}</td>
            <td class="payload-cell">${formatNumber(s.jumlah)} record</td>
          </tr>
        `
        )
        .join("");
    } else {
      tbody.innerHTML = '<tr><td colspan="5">Tidak ada baris quarantine untuk filter saat ini.</td></tr>';
    }
  }

  function renderDeltaLogSection() {
    const deltaLog = (state.snapshot && state.snapshot.delta_log) || {};
    const tables = deltaLog.tables || {};
    const selectedName = state.filters.deltaTable || deltaLog.default_table || Object.keys(tables)[0];
    const info = selectedName ? tables[selectedName] : null;

    if (!info) {
      $("delta-meta-strip").innerHTML = '<span class="meta-pill">Belum ada histori <code>_delta_log</code>.</span>';
      $("commit-timeline").innerHTML = "";
    } else {
      $("delta-meta-strip").innerHTML = `
        <span class="meta-pill">Versi: <strong>${formatNumber(info.version_count)}</strong></span>
        <span class="meta-pill">Parquet: <strong>${formatNumber(info.parquet_files_on_disk)}</strong></span>
        <span class="meta-pill">Data: <strong>${formatNumber(info.bytes_data)} B</strong></span>
        <span class="meta-pill">Log: <strong>${formatNumber(info.bytes_log)} B</strong></span>
        <span class="meta-pill">Kolom: <strong>${formatNumber((info.schema || []).length)}</strong></span>
      `;

      $("commit-timeline").innerHTML = (info.commits || [])
        .map((c) => {
          const op = String(c.operation || "UNKNOWN");
          const isMerge = op.toUpperCase().includes("MERGE");
          const metrics = c.operation_metrics || {};
          const chips = ["numOutputRows", "numSourceRows", "numTargetRowsUpdated", "numTargetRowsInserted", "numFiles"]
            .filter((k) => metrics[k] !== undefined)
            .map((k) => `<span class="metric-chip">${escapeHtml(k)}: <strong>${escapeHtml(metrics[k])}</strong></span>`)
            .join("");

          return `
            <div class="commit-item ${isMerge ? "op-merge" : ""}">
              <div class="commit-head">
                <div>
                  <span class="commit-ver">v${escapeHtml(c.version)}</span>
                  <span class="commit-op">${escapeHtml(op)}</span>
                  <span class="commit-ts">${escapeHtml(c.isolation_level || "Serializable")}</span>
                </div>
                <span class="commit-ts">${escapeHtml(formatTimestamp(c.timestamp))}</span>
              </div>
              <div class="commit-metrics">
                <span class="metric-chip">+${formatNumber(c.files_added)} add / -${formatNumber(c.files_removed)} remove</span>
                ${chips}
              </div>
              <details class="commit-details">
                <summary>Inspeksi commit JSON (${escapeHtml(c.log_file)})</summary>
                <pre>${escapeHtml(JSON.stringify({ log_file: c.log_file, actions: c.actions, parameters: c.operation_parameters, metrics: c.operation_metrics }, null, 2))}</pre>
              </details>
            </div>
          `;
        })
        .join("");
    }

    const tt = deltaLog.time_travel || {};
    const ttBox = $("timetravel-box");
    if (!tt.available) {
      ttBox.classList.add("hidden");
    } else {
      ttBox.classList.remove("hidden");
      $("tt-report-id").textContent = tt.report_id || "—";
      $("tt-note").textContent = tt.note || "";
      const before = tt.before || {};
      const after = tt.after || {};
      const keys = ["revision", "status_jalan", "jiwa_terdampak", "event_time", "received_at"];
      const card = (title, obj, refObj) => `
        <div class="tt-card">
          <h5>${escapeHtml(title)}</h5>
          ${keys
            .filter((k) => obj[k] !== undefined)
            .map((k) => {
              const diff = refObj && String(obj[k]) !== String(refObj[k]);
              return `<div class="tt-kv ${diff ? "changed" : ""}"><span>${escapeHtml(k)}</span><strong>${escapeHtml(obj[k])}</strong></div>`;
            })
            .join("")}
        </div>
      `;
      $("tt-grid").innerHTML =
        card("Versi " + (tt.version_before ?? 0) + " (Sebelum MERGE)", before, null) +
        card("Versi " + (tt.version_after ?? 1) + " (Setelah MERGE)", after, before);
    }
  }

  function renderExperiments(experiments) {
    const grid = $("exp-grid");
    if (!experiments || !experiments.length) {
      grid.innerHTML = "";
      return;
    }
    grid.innerHTML = experiments
      .map(
        (e) => `
        <article class="exp-card">
          <div class="exp-top">
            <span class="exp-id">${escapeHtml(e.id)}</span>
            <span class="cell-badge ${e.status === "LULUS" ? "ok" : "warn"}">${escapeHtml(e.status)}</span>
          </div>
          <h4>${escapeHtml(e.title)}</h4>
          <div class="exp-metric">${escapeHtml(e.metric)}</div>
          <p class="exp-detail">${escapeHtml(e.detail)}</p>
        </article>
      `
      )
      .join("");
  }

  // =========================================================================
  // SECTION 5: HISTORY LOG MONITORING (DATA UPDATES + WEBSITE VISITS)
  // =========================================================================
  function renderHistorySection() {
    const h = state.historyData;
    if (!h) return;
    const sum = h.summary || {};

    $("hist-total-visits").textContent = formatNumber(sum.total_visits);
    $("hist-visits-24h").textContent = "24 jam terakhir: " + formatNumber(sum.visits_24h);
    $("hist-last-visit").textContent = formatTimestamp(sum.last_visit_at);
    $("hist-unique-clients").textContent = "Klien unik: " + formatNumber(sum.unique_clients);
    $("hist-total-updates").textContent = formatNumber(sum.total_data_updates);
    $("hist-last-update").textContent = formatTimestamp(sum.last_data_update_at);
    $("hist-storage-mode").textContent = "Sumber: " + (sum.data_source || "—");

    const rows = h.combined_logs || [];
    $("count-history-logs").textContent = formatNumber(rows.length) + " entri";

    $("tbody-history-logs").innerHTML = rows.length
      ? rows
          .map((item) => {
            const isData = item.category === "data";
            const catBadge = isData
              ? '<span class="cell-badge ok">PEMBARUAN DATA</span>'
              : '<span class="cell-badge visit">KUNJUNGAN WEB</span>';
            const target = isData
              ? `<code>${escapeHtml(item.table || "delta")}</code>`
              : `<code>${escapeHtml(item.path || "/")}</code> <span class="cell-badge neutral">${escapeHtml(item.section || "web")}</span>`;
            const opBadge = isData
              ? `<span class="cell-badge info">${escapeHtml(item.operation || "WRITE")}</span>`
              : `<span class="cell-badge ${num(item.status_code) < 400 ? "ok" : "danger"}">${escapeHtml(item.method || "GET")} ${escapeHtml(item.status_code || 200)}</span>`;
            const detail = isData
              ? `${escapeHtml(item.summary || "")} · ${escapeHtml(item.isolation_level || "Serializable")}`
              : `${escapeHtml(item.user_agent_short || "Client")} · IP ${escapeHtml(item.client_ip_masked || "—")} · ${formatDecimal(item.duration_ms)} ms`;

            return `
              <tr>
                <td>${catBadge}</td>
                <td>${escapeHtml(formatTimestamp(item.timestamp))}</td>
                <td>${target}</td>
                <td>${opBadge}</td>
                <td class="payload-cell">${detail}</td>
              </tr>
            `;
          })
          .join("")
      : '<tr><td colspan="5">Belum ada entri log yang sesuai dengan filter saat ini.</td></tr>';
  }

  function renderAll() {
    if (!state.snapshot) return;
    renderHeaderMeta(state.snapshot.meta || {});
    renderOverview(state.snapshot.overview || {});
    renderMapData();
    renderGoldSection();
    renderQuarantineSection();
    renderDeltaLogSection();
    renderExperiments((state.snapshot.overview && state.snapshot.overview.experiments) || []);
  }

  // =========================================================================
  // SCROLLSPY & EVENT BINDINGS
  // =========================================================================
  function initScrollSpy() {
    const sections = ["sec-overview", "sec-map", "sec-gold", "sec-audit", "sec-history"]
      .map((id) => $(id))
      .filter(Boolean);
    if (!("IntersectionObserver" in window) || !sections.length) return;

    const obs = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          if (entry.isIntersecting) {
            const id = entry.target.id;
            document.querySelectorAll(".nav-link").forEach((l) => {
              l.classList.toggle("active", l.getAttribute("data-section") === id);
            });
          }
        });
      },
      { rootMargin: "-20% 0px -65% 0px", threshold: 0.05 }
    );
    sections.forEach((sec) => obs.observe(sec));
  }

  function syncWilayahFilter(val, autoFocusMap = false) {
    state.filters.wilayah = val;
    if ($("filter-wilayah")) $("filter-wilayah").value = val;
    if ($("nav-wilayah-filter")) $("nav-wilayah-filter").value = val;
    renderGoldSection();
    renderMapData();
    if (autoFocusMap && val) {
      const reg = findRegionCoords(val);
      if (reg && typeof reg.lat === "number" && typeof reg.lon === "number") {
        focusMapToNtt(reg.lat, reg.lon);
      }
    }
  }

  function bindEvents() {
    // Navbar links
    document.querySelectorAll(".nav-link").forEach((link) => {
      link.addEventListener("click", () => {
        const sec = link.getAttribute("data-section");
        document.querySelectorAll(".nav-link").forEach((l) => l.classList.toggle("active", l === link));
        if (sec) trackSectionView(sec);
      });
    });

    // Navbar quick filters & toggles
    $("nav-wilayah-filter").addEventListener("change", (e) => syncWilayahFilter(e.target.value, true));
    $("filter-wilayah").addEventListener("change", (e) => syncWilayahFilter(e.target.value, false));

    $("nav-layer-filter").addEventListener("change", (e) => {
      state.filters.layerHighlight = e.target.value;
      if (state.snapshot) renderOverview(state.snapshot.overview || {});
      $("sec-overview").scrollIntoView({ behavior: "smooth" });
    });

    $("btn-theme-toggle").addEventListener("click", () => {
      const curr = document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
      const next = curr === "dark" ? "light" : "dark";
      document.documentElement.setAttribute("data-theme", next);
      $("btn-theme-toggle").textContent = next === "dark" ? "Terang" : "Gelap";
      try {
        localStorage.setItem("pabd_kel2_theme", next);
      } catch (_e) {}
      updateMapThemeTiles();
    });

    $("btn-density-toggle").addEventListener("click", () => {
      const isCompact = document.body.classList.toggle("density-compact");
      $("btn-density-toggle").classList.toggle("active", isCompact);
      $("btn-density-toggle").textContent = isCompact ? "Normal" : "Ringkas";
      try {
        localStorage.setItem("pabd_kel2_density", isCompact ? "compact" : "normal");
      } catch (_e) {}
      if (state.map) setTimeout(() => state.map.invalidateSize(), 150);
    });

    $("btn-refresh").addEventListener("click", () => loadEverything(true));
    $("btn-refresh-logs").addEventListener("click", () => fetchHistoryLogs());

    // Map controls
    $("btn-focus-ntt").addEventListener("click", () => focusMapToNtt());
    $("hero-btn-ntt").addEventListener("click", () => {
      $("sec-map").scrollIntoView({ behavior: "smooth" });
      setTimeout(() => focusMapToNtt(), 200);
    });
    $("btn-focus-indonesia").addEventListener("click", () => focusMapToIndonesia());

    document.querySelectorAll("[data-map-mag]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.filters.mapMinMag = Number(btn.getAttribute("data-map-mag")) || 0;
        document.querySelectorAll("[data-map-mag]").forEach((b) => b.classList.toggle("active", b === btn));
        renderMapData();
      });
    });

    $("map-source-filter").addEventListener("change", (e) => {
      state.filters.mapSource = e.target.value;
      renderMapData();
    });

    $("toggle-ntt-regions").addEventListener("change", (e) => {
      state.filters.showNttRegions = e.target.checked;
      updateMapZoomLayers();
    });

    // Gold filters & view toggle
    $("filter-search").addEventListener("input", (e) => {
      state.filters.search = e.target.value;
      renderGoldSection();
    });
    $("filter-status-akses").addEventListener("change", (e) => {
      state.filters.statusAkses = e.target.value;
      renderGoldSection();
    });
    $("filter-fasilitas").addEventListener("change", (e) => {
      state.filters.fasilitas = e.target.value;
      renderGoldSection();
    });
    $("filter-kebutuhan").addEventListener("change", (e) => {
      state.filters.kebutuhan = e.target.value;
      renderGoldSection();
    });
    $("sort-prioritas").addEventListener("change", (e) => {
      state.filters.sortBy = e.target.value;
      renderGoldSection();
    });

    document.querySelectorAll("[data-prio-view]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const view = btn.getAttribute("data-prio-view");
        state.filters.prioView = view;
        document.querySelectorAll("[data-prio-view]").forEach((b) => {
          b.classList.toggle("active", b === btn);
          b.setAttribute("aria-selected", String(b === btn));
        });
        $("priority-meter-list").classList.toggle("hidden", view !== "cards");
        $("priority-table-wrap").classList.toggle("hidden", view !== "table");
      });
    });

    $("btn-reset-filter").addEventListener("click", () => {
      state.filters.wilayah = "";
      state.filters.search = "";
      state.filters.statusAkses = "semua";
      state.filters.fasilitas = "semua";
      state.filters.kebutuhan = "semua";
      state.filters.sortBy = "skor_prioritas";
      $("filter-wilayah").value = "";
      $("nav-wilayah-filter").value = "";
      $("filter-search").value = "";
      $("filter-status-akses").value = "semua";
      $("filter-fasilitas").value = "semua";
      $("filter-kebutuhan").value = "semua";
      $("sort-prioritas").value = "skor_prioritas";
      renderGoldSection();
      renderMapData();
    });

    // Audit filters
    $("filter-q-alasan").addEventListener("change", (e) => {
      state.filters.qAlasan = e.target.value;
      renderQuarantineSection();
    });
    $("filter-q-jenis").addEventListener("change", (e) => {
      state.filters.qJenis = e.target.value;
      renderQuarantineSection();
    });
    $("select-delta-table").addEventListener("change", (e) => {
      state.filters.deltaTable = e.target.value;
      renderDeltaLogSection();
    });

    // History log filters
    document.querySelectorAll("[data-log-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.filters.logType = btn.getAttribute("data-log-filter") || "all";
        document.querySelectorAll("[data-log-filter]").forEach((b) => {
          b.classList.toggle("active", b === btn);
          b.setAttribute("aria-selected", String(b === btn));
        });
        fetchHistoryLogs();
      });
    });

    let searchTimer = null;
    $("history-search").addEventListener("input", (e) => {
      state.filters.logSearch = e.target.value;
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => fetchHistoryLogs(), 220);
    });
  }

  async function loadEverything(forceRefresh = false) {
    const errBanner = $("error-banner");
    errBanner.classList.add("hidden");
    try {
      const snap = await fetchSnapshot(forceRefresh);
      state.snapshot = snap;
      populateFilterOptions(snap);
      renderAll();
      await fetchHistoryLogs();
    } catch (err) {
      $("error-banner-text").textContent = err && err.message ? err.message : String(err);
      errBanner.classList.remove("hidden");
    }
  }

  document.addEventListener("DOMContentLoaded", () => {
    initPreferences();
    bindEvents();
    initScrollSpy();
    loadEverything(false);
  });
})();
