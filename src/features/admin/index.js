(function () {
  function formatBytes(bytes) {
    if (!bytes) return "0 B";
    const units = ["B", "KB", "MB", "GB"];
    let size = bytes;
    let unitIndex = 0;
    while (size >= 1024 && unitIndex < units.length - 1) {
      size /= 1024;
      unitIndex += 1;
    }
    return `${size.toFixed(size >= 10 || unitIndex === 0 ? 0 : 1)} ${units[unitIndex]}`;
  }

  function escapeHTML(value) {
    return String(value)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function renderDetail(detail) {
    const job = detail.job;
    const query = job.query ? `?${escapeHTML(job.query)}` : "";
    const state = job.pending_targets.length ? "pending" : "done";
    return `
      <div class="details-grid">
        <dl class="details-list">
          <dt>Request</dt>
          <dd>${escapeHTML(job.method)} ${escapeHTML(job.path)}${query}</dd>
        </dl>
        <dl class="details-list">
          <dt>Body Size</dt>
          <dd>${formatBytes(job.body_size)}</dd>
        </dl>
        <dl class="details-list">
          <dt>Queue File</dt>
          <dd>${escapeHTML(job.body_path)}</dd>
        </dl>
        <dl class="details-list">
          <dt>Status</dt>
          <dd>${escapeHTML(state)}${job.locked ? " / locked" : ""}</dd>
        </dl>
      </div>
    `;
  }

  async function loadDetails(button) {
    const article = button.closest(".job");
    const target = article.querySelector(".job__details");
    const inner = article.querySelector(".job__details-inner");
    const adminPath = document.body.dataset.adminPath;
    const jobId = button.dataset.jobId;

    target.hidden = false;
    inner.innerHTML = '<div class="details-loading">Lade Dateigröße und Queue-Infos ...</div>';

    try {
      const response = await fetch(`${adminPath}?job=${encodeURIComponent(jobId)}&details=1`, {
        headers: { Accept: "application/json" }
      });
      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }
      const detail = await response.json();
      inner.innerHTML = renderDetail(detail);
      button.textContent = "Details neu laden";
    } catch (error) {
      inner.innerHTML = `<div class="details-error">Details konnten nicht geladen werden: ${escapeHTML(error.message)}</div>`;
    }
  }

  for (const button of document.querySelectorAll(".details-button")) {
    button.addEventListener("click", function () {
      loadDetails(button);
    });
  }
})();
