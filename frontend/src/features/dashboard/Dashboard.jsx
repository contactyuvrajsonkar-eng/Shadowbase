
import { useCallback, useEffect, useState } from "react";
import ErrorMonitor from "./ErrorMonitor";
import SQLEditor from "../../components/SQLEditor";
import {
  connectToEvents,
  getMetrics,
  getSqlErrors,
} from "./api";
import "./Dashboard.css";

function Dashboard() {
  const [activePage, setActivePage] = useState("dashboard");

  const [metrics, setMetrics] = useState({
    queriesReplayed: 0,
    errorCount: 0,
    errorRatePercent: 0,
    lagMs: 0,
  });

  const [isOnline, setIsOnline] = useState(false);
  const [isLoading, setIsLoading] = useState(true);
  const [activity, setActivity] = useState([]);
  const [currentTime, setCurrentTime] = useState("");
  const [retryCount, setRetryCount] = useState(0);
  const [sqlErrors, setSqlErrors] = useState([]);

  const sandboxId = import.meta.env.VITE_SANDBOX_ID;

  // Update current time
  useEffect(() => {
    const updateTime = () => {
      setCurrentTime(
        new Date().toLocaleTimeString([], {
          hour: "2-digit",
          minute: "2-digit",
          second: "2-digit",
        })
      );
    };

    updateTime();

    const interval = setInterval(updateTime, 1000);

    return () => clearInterval(interval);
  }, []);

  // Connect to backend
  useEffect(() => {
    let cancelled = false;
    let eventSource;

    const loadBackend = async () => {
      setIsLoading(true);

      try {
        // Get initial metrics
        const initialMetrics = await getMetrics(sandboxId);

        if (cancelled) return;

        setMetrics(initialMetrics);
        setIsOnline(true);

        // Load existing SQL errors
        try {
          const initialErrors = await getSqlErrors(sandboxId);

          if (cancelled) return;

          setSqlErrors(initialErrors);
        } catch (error) {
          console.error(
            "Failed to load existing SQL errors:",
            error
          );
        }

        // Connect to live SSE events
        eventSource = connectToEvents(
          sandboxId,

          // Metrics event
          (eventData) => {
            if (cancelled) return;

            setMetrics(eventData);
            setIsOnline(true);

            setActivity((previous) => [
              {
                id: `event-${Date.now()}-${Math.random()}`,
                title: "Live metrics updated",
                description:
                  `${eventData.queriesReplayed.toLocaleString()} queries replayed, ` +
                  `${eventData.errorCount} errors`,
                time: "Just now",
              },
              ...previous,
            ].slice(0, 5));
          },

          // SQL error event
          (sqlError) => {
            if (cancelled) return;

            console.log("SQL error received:", sqlError);

            setSqlErrors((previous) => [
              sqlError,
              ...previous,
            ].slice(0, 20));
          },

          // Connection error
          () => {
            if (!cancelled) {
              setIsOnline(false);
            }
          }
        );
      } catch (error) {
        if (!cancelled) {
          console.error("Backend connection failed:", error);
          setIsOnline(false);
        }
      } finally {
        if (!cancelled) {
          setIsLoading(false);
        }
      }
    };

    loadBackend();

    return () => {
      cancelled = true;

      if (eventSource) {
        eventSource.close();
      }
    };
  }, [sandboxId, retryCount]);

  // Retry backend connection
  const handleRetry = useCallback(() => {
    setRetryCount((count) => count + 1);
  }, []);

  return (
    <div className="app-layout">
      {/* Sidebar */}
      <aside className="sidebar">
        <div className="brand">
          <span className="brand-icon">◉</span>
          <span>ShadowBase</span>
        </div>

        <nav className="sidebar-nav">
          <button
            className={`nav-item ${
              activePage === "dashboard" ? "active" : ""
            }`}
            onClick={() => setActivePage("dashboard")}
          >
            <span className="nav-icon">🛢️</span>
            <span>Dashboard</span>
          </button>

          <button
            className={`nav-item ${
              activePage === "errors" ? "active" : ""
            }`}
            onClick={() => setActivePage("errors")}
          >
            <span className="nav-icon">⚠️</span>
            <span>Error Monitor</span>
          </button>
          <button
            className={`nav-item ${
              activePage === "editor" ? "active" : ""
            }`}
            onClick={() => setActivePage("editor")}
          >
            <span className="nav-icon">⌨️</span>
            <span>SQL Editor</span>
          </button>
        </nav>

        {/* System Status */}
        <div className="system-status">
          <div
            className={`online-indicator ${
              isOnline ? "online" : "offline"
            }`}
          />

          <div>
            <div className="system-title">
              {isLoading
                ? "Connecting..."
                : isOnline
                  ? "System Online"
                  : "Backend Offline"}
            </div>

            <div className="last-updated">
              {isLoading
                ? "Checking backend connection..."
                : `Last updated: ${currentTime}`}
            </div>
          </div>

          {!isLoading && !isOnline && (
            <button
              className="retry-button"
              onClick={handleRetry}
            >
              Retry
            </button>
          )}
        </div>
      </aside>

      {/* Main Content */}
      <main className="main-content">
          {activePage === "errors" ? (
          <ErrorMonitor sqlErrors={sqlErrors} />
            ) : activePage === "editor" ? (
          <SQLEditor sandboxId={sandboxId} />
         ) : (
          <>
            {/* Dashboard Header */}
            <header className="dashboard-header">
              <h1>ShadowBase Dashboard</h1>
              <p>ZeroDowntime Schema Migration Sandbox</p>
            </header>

            {/* Overview */}
            <section className="overview-section">
              <h2>Overview</h2>

              <p className="overview-subtitle">
                Track database activity and migration performance
              </p>

              <div className="metrics-grid">
                {/* Queries Replayed */}
                <div className="metric-card">
                  <div className="metric-card-top">
                    <div className="metric-symbol queries-symbol">
                      ↻
                    </div>

                    <span className="live-badge">
                      <span className="live-dot" />
                      {isOnline ? "Live" : "Offline"}
                    </span>
                  </div>

                  <p className="metric-label">
                    Queries Replayed
                  </p>

                  <h3>
                    {metrics.queriesReplayed.toLocaleString()}
                  </h3>

                  <span className="metric-positive">
                    {isOnline
                      ? "Live backend metric"
                      : "Waiting for backend"}
                  </span>
                </div>

                {/* Error Count */}
                <div className="metric-card">
                  <div className="metric-card-top">
                    <div className="metric-symbol error-symbol">
                      !
                    </div>

                    <span className="live-badge">
                      <span className="live-dot" />
                      {isOnline ? "Live" : "Offline"}
                    </span>
                  </div>

                  <p className="metric-label">
                    Error Count
                  </p>

                  <h3>{metrics.errorCount}</h3>

                  <span className="metric-warning">
                    {isOnline
                      ? "Live backend metric"
                      : "Waiting for backend"}
                  </span>
                </div>

                {/* Error Rate */}
                <div className="metric-card">
                  <div className="metric-card-top">
                    <div className="metric-symbol rate-symbol">
                      %
                    </div>

                    <span className="live-badge">
                      <span className="live-dot" />
                      {isOnline ? "Live" : "Offline"}
                    </span>
                  </div>

                  <p className="metric-label">
                    Error Rate
                  </p>

                  <h3>{metrics.errorRatePercent}%</h3>

                  <span className="metric-positive">
                    {isOnline
                      ? "Live backend metric"
                      : "Waiting for backend"}
                  </span>
                </div>

                {/* Replication Lag */}
                <div className="metric-card">
                  <div className="metric-card-top">
                    <div className="metric-symbol lag-symbol">
                      ◷
                    </div>

                    <span className="live-badge">
                      <span className="live-dot" />
                      {isOnline ? "Live" : "Offline"}
                    </span>
                  </div>

                  <p className="metric-label">
                    Replication Lag
                  </p>

                  <h3>{metrics.lagMs} ms</h3>

                  <span className="metric-positive">
                    {isOnline
                      ? "Live backend metric"
                      : "Waiting for backend"}
                  </span>
                </div>
              </div>
            </section>

            {/* Recent Activity */}
            <section className="activity-section">
              <div className="section-header">
                <div>
                  <h2>Recent Activity</h2>

                  <p>
                    {isOnline
                      ? "Live updates from the backend"
                      : "Backend activity will appear when connected"}
                  </p>
                </div>

                <span className="activity-live-badge">
                  <span className="live-dot" />
                  {isOnline ? "Live Updates" : "Offline"}
                </span>
              </div>

              <div className="activity-list">
                {activity.length === 0 ? (
                  <div className="empty-activity">
                    {isLoading
                      ? "Connecting to ShadowBase backend..."
                      : isOnline
                        ? "Waiting for live activity..."
                        : "No live activity available. Check the backend connection."}
                  </div>
                ) : (
                  activity.map((item) => (
                    <div
                      className="activity-item"
                      key={item.id}
                    >
                      <div className="activity-status">
                        ✓
                      </div>

                      <div className="activity-content">
                        <h3>{item.title}</h3>
                        <p>{item.description}</p>
                      </div>

                      <span className="activity-time">
                        {item.time}
                      </span>
                    </div>
                  ))
                )}
              </div>
            </section>
          </>
        )}
      </main>
    </div>
  );
}

export default Dashboard;
