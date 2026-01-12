"""Minimal web UI for monitoring jobs."""

from __future__ import annotations

import threading
from typing import Optional

from flask import Flask, jsonify


def create_app(tracker) -> Flask:
    app = Flask(__name__)

    @app.get("/")
    def index():
        return """
        <!doctype html>
        <html>
        <head>
            <title>Emulated Spark UI</title>
            <style>
                :root {
                    --ink: #1a1a1a;
                    --muted: #5a5a5a;
                    --cream: #f6f1e7;
                    --gold: #c48a3f;
                    --teal: #2c7a7b;
                    --rose: #b34f63;
                    --card: #fffdfa;
                    --line: #e3dccf;
                }
                body {
                    font-family: "Palatino Linotype", "Book Antiqua", Palatino, serif;
                    margin: 0;
                    color: var(--ink);
                    background:
                        radial-gradient(1200px 600px at 10% 0%, #efe3cf 0%, transparent 60%),
                        radial-gradient(900px 500px at 90% 10%, #e6efe7 0%, transparent 55%),
                        var(--cream);
                }
                header {
                    padding: 2.5rem 3rem 1rem;
                    border-bottom: 1px solid var(--line);
                    background: linear-gradient(90deg, rgba(196,138,63,0.08), transparent 60%);
                }
                h1 { margin: 0; letter-spacing: 0.04em; }
                .subtitle { color: var(--muted); margin-top: 0.4rem; }
                .grid {
                    display: grid;
                    grid-template-columns: 1.1fr 2fr;
                    gap: 1.5rem;
                    padding: 2rem 3rem 3rem;
                }
                .panel {
                    background: var(--card);
                    border: 1px solid var(--line);
                    border-radius: 14px;
                    padding: 1.25rem 1.5rem;
                    box-shadow: 0 10px 30px rgba(0, 0, 0, 0.06);
                }
                .metric {
                    display: flex;
                    justify-content: space-between;
                    padding: 0.6rem 0;
                    border-bottom: 1px dashed var(--line);
                }
                .metric:last-child { border-bottom: none; }
                #refreshToggle { cursor: pointer; }
                .tabs {
                    display: flex;
                    gap: 0.6rem;
                    flex-wrap: wrap;
                    margin: 0.6rem 0 1rem;
                }
                .tab {
                    border: 1px solid var(--line);
                    padding: 0.35rem 0.8rem;
                    border-radius: 999px;
                    font-size: 0.85rem;
                    cursor: pointer;
                    background: #fff;
                }
                .tab.active {
                    border-color: var(--teal);
                    color: var(--teal);
                    background: rgba(44, 122, 123, 0.08);
                }
                .jobs { display: grid; gap: 1rem; }
                .job {
                    background: #ffffff;
                    border: 1px solid var(--line);
                    border-radius: 12px;
                    padding: 1rem 1.2rem;
                    position: relative;
                    overflow: hidden;
                    animation: rise 0.4s ease;
                }
                .job:before {
                    content: "";
                    position: absolute;
                    left: 0;
                    top: 0;
                    bottom: 0;
                    width: 6px;
                    background: var(--gold);
                }
                .job .title {
                    display: flex;
                    align-items: center;
                    justify-content: space-between;
                    gap: 1rem;
                }
                .pill {
                    font-size: 0.75rem;
                    padding: 0.2rem 0.6rem;
                    border-radius: 999px;
                    background: rgba(26, 26, 26, 0.08);
                }
                .job .row {
                    display: flex;
                    flex-wrap: wrap;
                    gap: 0.8rem;
                    margin-top: 0.5rem;
                }
                .badge {
                    font-size: 0.75rem;
                    padding: 0.2rem 0.6rem;
                    border-radius: 999px;
                    background: rgba(44, 122, 123, 0.15);
                    color: var(--teal);
                    text-transform: uppercase;
                    letter-spacing: 0.08em;
                }
                .badge.finished { background: rgba(196,138,63,0.2); color: var(--gold); }
                .badge.running { background: rgba(44, 122, 123, 0.2); color: var(--teal); }
                .badge.error { background: rgba(179,79,99,0.2); color: var(--rose); }
                .meta { color: var(--muted); font-size: 0.9rem; margin-top: 0.4rem; }
                .progress {
                    height: 8px;
                    border-radius: 999px;
                    background: #efe7da;
                    overflow: hidden;
                    margin-top: 0.8rem;
                }
                .bar {
                    height: 100%;
                    background: linear-gradient(90deg, var(--teal), var(--gold));
                    width: 0%;
                    transition: width 0.6s ease;
                }
                .detail {
                    margin-top: 0.8rem;
                    background: #fbf8f1;
                    border: 1px dashed var(--line);
                    border-radius: 10px;
                    padding: 0.8rem;
                    font-size: 0.85rem;
                    color: var(--muted);
                }
                .detail strong { color: var(--ink); }
                .stage {
                    border: 1px solid var(--line);
                    border-radius: 10px;
                    padding: 0.6rem 0.8rem;
                    margin-top: 0.6rem;
                    background: #fff;
                }
                .stage-title {
                    display: flex;
                    justify-content: space-between;
                    align-items: center;
                    font-size: 0.9rem;
                }
                .stage-meta {
                    margin-top: 0.3rem;
                    color: var(--muted);
                    font-size: 0.8rem;
                }
                .empty {
                    padding: 1.4rem;
                    text-align: center;
                    color: var(--muted);
                    border: 1px dashed var(--line);
                    border-radius: 12px;
                }
                .footer {
                    text-align: center;
                    color: var(--muted);
                    font-size: 0.85rem;
                    padding: 1.5rem 0 2.5rem;
                }
                @keyframes rise {
                    from { transform: translateY(6px); opacity: 0; }
                    to { transform: translateY(0); opacity: 1; }
                }
                @media (max-width: 900px) {
                    .grid { grid-template-columns: 1fr; padding: 1.5rem; }
                    header { padding: 2rem 1.5rem 1rem; }
                }
            </style>
        </head>
        <body>
            <header>
                <h1>Emulated Spark UI</h1>
                <div class="subtitle">Job submission and progress tracking</div>
            </header>
            <div class="grid">
                <section class="panel">
                    <h2>Cluster Snapshot</h2>
                    <div class="metric"><span>Total Jobs</span><strong id="totalJobs">0</strong></div>
                    <div class="metric"><span>Running</span><strong id="runningJobs">0</strong></div>
                    <div class="metric"><span>Finished</span><strong id="finishedJobs">0</strong></div>
                    <div class="metric"><span>Errors</span><strong id="errorJobs">0</strong></div>
                    <div class="metric"><span>Last Refresh</span><strong id="lastRefresh">-</strong></div>
                    <div class="metric"><span>Active Refresh</span><strong id="refreshToggle">ON</strong></div>
                </section>
                <section class="panel">
                    <h2>Jobs</h2>
                    <div class="tabs">
                        <div class="tab active" data-filter="all">All</div>
                        <div class="tab" data-filter="running">Running</div>
                        <div class="tab" data-filter="finished">Finished</div>
                        <div class="tab" data-filter="error">Errors</div>
                    </div>
                    <div class="jobs" id="jobs"></div>
                </section>
            </div>
            <div class="footer">Auto-refreshes every 2 seconds</div>
            <script>
                let activeFilter = "all";
                let autoRefresh = true;

                function formatBytes(value) {
                    if (!value) return '0 B';
                    const units = ['B', 'KB', 'MB', 'GB'];
                    let idx = 0;
                    let num = value;
                    while (num >= 1024 && idx < units.length - 1) {
                        num /= 1024;
                        idx += 1;
                    }
                    return `${num.toFixed(1)} ${units[idx]}`;
                }

                document.querySelectorAll('.tab').forEach(tab => {
                    tab.addEventListener('click', () => {
                        document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
                        tab.classList.add('active');
                        activeFilter = tab.dataset.filter;
                        refresh();
                    });
                });

                document.getElementById('refreshToggle').addEventListener('click', () => {
                    autoRefresh = !autoRefresh;
                    document.getElementById('refreshToggle').textContent = autoRefresh ? 'ON' : 'OFF';
                });

                async function refresh() {
                    const res = await fetch('/api/jobs');
                    const data = await res.json();
                    const jobs = Object.values(data);
                    const container = document.getElementById('jobs');
                    container.innerHTML = '';
                    const now = Date.now() / 1000;
                    let running = 0;
                    let finished = 0;
                    let errors = 0;
                    const filtered = jobs.filter(job => {
                        const hasErrors = job.errors && job.errors.length > 0;
                        const status = hasErrors ? 'error' : job.status;
                        if (activeFilter === 'all') return true;
                        return status === activeFilter;
                    });

                    filtered.sort((a, b) => b.created_at - a.created_at).forEach(job => {
                        const el = document.createElement('div');
                        el.className = 'job';
                        const progress = job.total_tasks ? Math.round((job.completed_tasks / job.total_tasks) * 100) : 0;
                        const duration = Math.max(0, now - job.created_at).toFixed(1);
                        const hasErrors = job.errors && job.errors.length > 0;
                        const status = hasErrors ? 'error' : job.status;
                        const errorMsg = hasErrors ? job.errors[job.errors.length - 1] : '';
                        const metrics = job.metrics || {};
                        const stages = job.stages || [];
                        const stageHtml = stages.map(stage => {
                            const stageProgress = stage.total_tasks ? Math.round((stage.completed_tasks / stage.total_tasks) * 100) : 0;
                            return `
                                <div class="stage">
                                    <div class="stage-title">
                                        <strong>${stage.name}</strong>
                                        <span class="pill">${stage.type}</span>
                                    </div>
                                    <div class="stage-meta">
                                        Tasks ${stage.completed_tasks}/${stage.total_tasks} · ${stageProgress}% · ${Math.round(stage.metrics.duration_ms)} ms
                                    </div>
                                </div>
                            `;
                        }).join('');
                        el.innerHTML = `
                            <div class="title">
                                <strong>${job.id}</strong>
                                <span class="badge ${status}">${status}</span>
                            </div>
                            <div class="meta">${job.description}</div>
                            <div class="row">
                                <span class="pill">Tasks ${job.completed_tasks}/${job.total_tasks}</span>
                                <span class="pill">Duration ${duration}s</span>
                                <span class="pill">Progress ${progress}%</span>
                            </div>
                            <div class="progress"><div class="bar" style="width:${progress}%"></div></div>
                            <div class="detail">
                                <strong>Metrics:</strong>
                                Records ${metrics.records_in || 0} → ${metrics.records_out || 0},
                                Output ${formatBytes(metrics.bytes_out || 0)},
                                Shuffle ${formatBytes(metrics.shuffle_bytes || 0)}
                            </div>
                            ${stageHtml}
                            ${hasErrors ? `<div class="detail"><strong>Latest Error:</strong> ${errorMsg}</div>` : ''}
                        `;
                        container.appendChild(el);
                        if (status === 'running') running += 1;
                        if (status === 'finished') finished += 1;
                        if (status === 'error') errors += 1;
                    });
                    if (filtered.length === 0) {
                        const empty = document.createElement('div');
                        empty.className = 'empty';
                        empty.textContent = 'No jobs match the current filter.';
                        container.appendChild(empty);
                    }
                    document.getElementById('totalJobs').textContent = jobs.length;
                    document.getElementById('runningJobs').textContent = running;
                    document.getElementById('finishedJobs').textContent = finished;
                    document.getElementById('errorJobs').textContent = errors;
                    document.getElementById('lastRefresh').textContent = new Date().toLocaleTimeString();
                }
                refresh();
                setInterval(() => {
                    if (autoRefresh) refresh();
                }, 2000);
            </script>
        </body>
        </html>
        """

    @app.get("/api/jobs")
    def jobs():
        return jsonify(tracker.snapshot())

    return app


class WebUI:
    def __init__(self, tracker, host: str = "127.0.0.1", port: int = 4040):
        self.tracker = tracker
        self.host = host
        self.port = port
        self._thread: Optional[threading.Thread] = None
        self._app = create_app(tracker)

    def start(self):
        self._thread = threading.Thread(
            target=self._app.run,
            kwargs={"host": self.host, "port": self.port, "debug": False, "use_reloader": False},
            daemon=True,
        )
        self._thread.start()

    def stop(self):
        # Flask dev server does not expose a simple programmatic stop; leave as daemon.
        pass
