
import { useState } from "react";
import "./ErrorMonitor.css";

function ErrorMonitor({ sqlErrors = [] }) {
  const [searchTerm, setSearchTerm] = useState("");
  const [operationFilter, setOperationFilter] = useState("ALL");

  const clearFilters = () => {
    setSearchTerm("");
    setOperationFilter("ALL");
  };

  // Count errors by SQL operation
  const insertErrors = sqlErrors.filter(
    (error) => error.operation?.toUpperCase() === "INSERT"
  ).length;

  const updateErrors = sqlErrors.filter(
    (error) => error.operation?.toUpperCase() === "UPDATE"
  ).length;

  const selectErrors = sqlErrors.filter(
    (error) => error.operation?.toUpperCase() === "SELECT"
  ).length;

  const deleteErrors = sqlErrors.filter(
    (error) => error.operation?.toUpperCase() === "DELETE"
  ).length;

  // Search and filter SQL errors
  const filteredErrors = sqlErrors.filter((error) => {
    const searchText = [
      error.operation,
      error.tableName,
      error.message,
      error.sqlState,
    ]
      .join(" ")
      .toLowerCase();

    const matchesSearch = searchText.includes(
      searchTerm.trim().toLowerCase()
    );

    const matchesOperation =
      operationFilter === "ALL" ||
      (error.operation || "").toUpperCase() === operationFilter;

    return matchesSearch && matchesOperation;
  });

  return (
    <div className="error-monitor-page">
      {/* Header */}
      <header className="error-monitor-header">
        <div className="error-header-left">
          <div>
            <h1>SQL Error Monitor</h1>
            <p>
              Monitor and track SQL errors across shadow traffic in real time
            </p>
          </div>
        </div>

        <div className="error-header-actions">
          <div className="live-badge">
            <span className="live-dot"></span>
            Live
          </div>
        </div>
      </header>

      {/* Error Summary */}
      <section className="error-summary">
        <div className="summary-card active-card">
          <div className="summary-icon">!</div>
          <div className="summary-content">
            <span>Total SQL Errors</span>
            <strong>{sqlErrors.length}</strong>
          </div>
        </div>

        <div className="summary-card exception-card">
          <div className="summary-icon">▣</div>
          <div className="summary-content">
            <span>INSERT Errors</span>
            <strong>{insertErrors}</strong>
          </div>
        </div>

        <div className="summary-card rate-card">
          <div className="summary-icon">↻</div>
          <div className="summary-content">
            <span>UPDATE Errors</span>
            <strong>{updateErrors}</strong>
          </div>
        </div>

        <div className="summary-card">
          <div className="summary-icon">⌕</div>
          <div className="summary-content">
            <span>SELECT Errors</span>
            <strong>{selectErrors}</strong>
          </div>
        </div>

        <div className="summary-card">
          <div className="summary-icon">⌫</div>
          <div className="summary-content">
            <span>DELETE Errors</span>
            <strong>{deleteErrors}</strong>
          </div>
        </div>
      </section>

      {/* Recent SQL Errors */}
      <section className="error-main-grid">
        <div className="recent-errors-card">
          <div className="section-header">
            <div className="section-title">
              <span className="section-status-dot"></span>
              <div>
                <h2>Recent SQL Errors</h2>
              </div>
            </div>
          </div>

          {/* Search and Operation Filter */}
          <div className="error-controls">
            <input
              type="text"
              className="error-search-input"
              placeholder="Search by operation, table, message or SQL state..."
              value={searchTerm}
              onChange={(event) => setSearchTerm(event.target.value)}
            />

            <select
              className="error-operation-filter"
              value={operationFilter}
              onChange={(event) =>
                setOperationFilter(event.target.value)
              }
            >
              <option value="ALL">All Operations</option>
              <option value="SELECT">SELECT</option>
              <option value="UPDATE">UPDATE</option>
              <option value="INSERT">INSERT</option>
              <option value="DELETE">DELETE</option>
            </select>
          </div>

          {/* Error Table */}
          <div className="error-table-wrapper">
            {sqlErrors.length === 0 ? (
              <div className="empty-errors">
                <div className="empty-error-icon">✓</div>
                <h3>No SQL errors received</h3>
                <p>
                  Waiting for SQL exceptions from shadow traffic...
                </p>
              </div>
            ) : filteredErrors.length === 0 ? (
              <div className="empty-errors">
                <h3>No matching errors found</h3>
                <p>Try another search or operation filter.</p>

                <button
                  className="clear-filters-button"
                  onClick={clearFilters}
                >
                  Clear Filters
                </button>
              </div>
            ) : (
              <table className="error-table">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Operation</th>
                    <th>Table</th>
                    <th>Message</th>
                    <th>SQL State</th>
                  </tr>
                </thead>

                <tbody>
                  {filteredErrors.map((error, index) => (
                    <tr
                      key={
                        error.eventId ||
                        `${error.occurredAt}-${index}`
                      }
                    >
                      <td className="error-time-cell">
                        {error.occurredAt
                          ? new Date(
                              error.occurredAt
                            ).toLocaleTimeString()
                          : "--"}
                      </td>

                      <td>
                        <span className="level-badge error">
                          {error.operation || "--"}
                        </span>
                      </td>

                      <td className="error-location-cell">
                        {error.tableName || "--"}
                      </td>

                      <td className="error-message-cell">
                        {error.message || "--"}
                      </td>

                      <td>
                        <span className="status-badge active">
                          {error.sqlState || "--"}
                        </span>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>
      </section>
    </div>
  );
}

export default ErrorMonitor;