import "./ErrorMonitor.css";

function ErrorMonitor() {
  const errors = [
    {
      id: 1,
      time: "16:47:18",
      level: "ERROR",
      message: "Table 'books' not found",
      location: "BookService.java:72",
      status: "Active",
    },
    {
      id: 2,
      time: "16:46:50",
      level: "ERROR",
      message: "Syntax error near 'FROM'",
      location: "QueryExecutor.java:45",
      status: "Active",
    },
    {
      id: 3,
      time: "16:46:12",
      level: "WARN",
      message: "Slow query detected (1.2s)",
      location: "QueryMonitor.java:38",
      status: "Resolved",
    },
    {
      id: 4,
      time: "16:39:47",
      level: "ERROR",
      message: "Connection timeout",
      location: "DatabaseConfig.java:27",
      status: "Active",
    },
    {
      id: 5,
      time: "16:38:33",
      level: "INFO",
      message: "Database reconnected",
      location: "ConnectionManager.java:19",
      status: "Resolved",
    },
  ];

  return (
    <div className="error-monitor-page">
      {/* HEADER */}
      <header className="error-monitor-header">
        <div className="error-header-left">
          <div>
            <h1>Live Error Console</h1>
            <p>Monitor SQL errors and system health in real-time</p>
          </div>
        </div>

        <div className="error-header-actions">
          <div className="live-badge">
            <span className="live-dot"></span>
            Live
          </div>
        </div>
      </header>

      {/* METRICS */}
      <section className="error-summary">
        <div className="summary-card active-card">
          <div className="summary-icon">!</div>

          <div className="summary-content">
            <span>Active Errors</span>
            <strong>5</strong>
          </div>
        </div>

        <div className="summary-card exception-card">
          <div className="summary-icon">▣</div>

          <div className="summary-content">
            <span>Total Exceptions</span>
            <strong>12</strong>
          </div>
        </div>

        <div className="summary-card rate-card">
          <div className="summary-icon">%</div>

          <div className="summary-content">
            <span>Error Rate</span>
            <strong>0.24%</strong>
          </div>
        </div>
      </section>

      {/* RECENT ERRORS */}
      <section className="error-main-grid">
        <div className="recent-errors-card">
          <div className="section-header">
            <div className="section-title">
              <span className="section-status-dot"></span>

              <div>
                <h2>Recent Errors</h2>
              </div>
            </div>

            <button className="view-all-button" type="button">
              View All
              <span>→</span>
            </button>
          </div>

          <div className="error-table-wrapper">
            <table className="error-table">
              <thead>
                <tr>
                  <th>Time</th>
                  <th>Level</th>
                  <th>Message</th>
                  <th>Location</th>
                  <th>Status</th>
                </tr>
              </thead>

              <tbody>
                {errors.map((error) => (
                  <tr key={error.id}>
                    <td className="error-time-cell">
                      {error.time}
                    </td>

                    <td>
                      <span
                        className={`level-badge ${error.level.toLowerCase()}`}
                      >
                        {error.level}
                      </span>
                    </td>

                    <td className="error-message-cell">
                      {error.message}
                    </td>

                    <td className="error-location-cell">
                      {error.location}
                    </td>

                    <td>
                      <span
                        className={`status-badge ${
                          error.status.toLowerCase()
                        }`}
                      >
                        {error.status}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </section>
    </div>
  );
}

export default ErrorMonitor;