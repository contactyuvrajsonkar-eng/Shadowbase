
import { useState } from "react";
import Editor from "@monaco-editor/react";
import "./SQLEditor.css";
import {
  applyMigration,
  getSqlErrors,
} from "../features/dashboard/api";

function SQLEditor({ sandboxId }) {
  const [sql, setSql] = useState(
    "CREATE TABLE students (\n" +
    "    id INT PRIMARY KEY,\n" +
    "    name VARCHAR(100),\n" +
    "    email VARCHAR(100)\n" +
    ");"
  );

  const [result, setResult] = useState(
    "Run a query to see the output here."
  );

  const [status, setStatus] = useState("Ready");
  const [isRunning, setIsRunning] = useState(false);
  const [sqlErrors, setSqlErrors] = useState([]);

  // Run SQL Query (temporary frontend demo)
 
const runQuery = async () => {
  if (!sql.trim()) {
    setResult("Please enter an SQL query.");
    setStatus("Failed");
    return;
  }

  if (!sandboxId) {
    setResult("Sandbox ID is missing. Please configure VITE_SANDBOX_ID.");
    setStatus("Failed");
    return;
  }

  if (isRunning) return;

  setIsRunning(true);
  setStatus("Running");
  setResult("Submitting migration to backend...");

  try {
    const data = await applyMigration(sandboxId, sql);

    setStatus(data.status === "APPLIED" ? "Success" : "Failed");

    setResult(
      `Migration ID: ${data.migrationId}\n` +
      `Sandbox ID: ${data.sandboxId}\n` +
      `Status: ${data.status}\n` +
      `Applied At: ${data.appliedAt}`
    );
  } catch (error) {
    setStatus("Failed");
    setResult(`Migration failed: ${error.message}`);
  } finally {
    setIsRunning(false);
  }
};

const fetchSqlErrors = async () => {
  if (!sandboxId) {
    setResult("Sandbox ID is missing.");
    setStatus("Failed");
    return;
  }

  try {
    const errors = await getSqlErrors(sandboxId);
    setSqlErrors(errors);
  } catch (error) {
    setResult(`Unable to fetch SQL errors: ${error.message}`);
  }
};

  // Clear Editor
  const clearEditor = () => {
    setSql("");
    setResult("Run a query to see the output here.");
    setStatus("Ready");
  };

  // Save SQL Script
  const saveScript = () => {
    if (!sql.trim()) {
      setResult("Please enter an SQL script before saving.");
      setStatus("Failed");
      return;
    }

    try {
      localStorage.setItem("shadowbase_saved_sql", sql);
      setResult("SQL script saved successfully.");
      setStatus("Success");
    } catch {
      setResult("Unable to save the script in browser storage.");
      setStatus("Failed");
    }
  };

  // Load Saved SQL Script
  const loadScript = () => {
    try {
      const savedSQL = localStorage.getItem("shadowbase_saved_sql");

      if (!savedSQL) {
        setResult("No saved SQL script found.");
        setStatus("Failed");
        return;
      }

      setSql(savedSQL);
      setResult("Saved SQL script loaded successfully.");
      setStatus("Success");
    } catch {
      setResult("Unable to load the saved script.");
      setStatus("Failed");
    }
  };

  // Export SQL Script
  const exportScript = () => {
    if (!sql.trim()) {
      setResult("Please enter an SQL script before exporting.");
      setStatus("Failed");
      return;
    }

    const blob = new Blob([sql], {
      type: "text/sql;charset=utf-8"
    });

    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");

    link.href = url;
    link.download = "shadowbase_migration.sql";

    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);

    URL.revokeObjectURL(url);

    setResult("SQL script exported successfully.");
    setStatus("Success");
  };

  return (
    <div className="sql-container">

      <div className="sql-header">
        <h1>ShadowBase SQL Editor</h1>
        <p>Write, edit and execute SQL queries</p>
      </div>

      <div className="sql-workspace">

        <div className="sql-toolbar">

          <div className="toolbar-left">

            <button
              className="run-btn"
              onClick={runQuery}
              disabled={isRunning}
            >
              {isRunning ? "Running..." : "▶ Run Query"}
            </button>

            <button
              className="clear-btn"
              onClick={clearEditor}
              disabled={isRunning}
            >
              Clear Editor
            </button>

            <button
              className="run-btn"
              onClick={saveScript}
              disabled={isRunning}
            >
              Save Script
            </button>

            <button
              className="run-btn"
              onClick={loadScript}
              disabled={isRunning}
            >
              Load Script
            </button>

            <button
              className="run-btn"
              onClick={exportScript}
              disabled={isRunning}
            >
              Export Script
            </button>

          </div>

          <div className={`sql-status ${status.toLowerCase()}`}>
            <span className="status-dot"></span>
            {status}
          </div>

        </div>

        
<div className="sql-editor-box">
  <Editor
    height="460px"
    language="sql"
    theme="vs-dark"
    value={sql}
    onChange={(value) => setSql(value || "")}
    options={{
      minimap: { enabled: false },
      fontSize: 15,
      lineNumbers: "on",
      automaticLayout: true,
      wordWrap: "on",
      scrollBeyondLastLine: false,
      padding: { top: 15 },
      tabSize: 4
    }}
  />
</div>

<div className="results-section">
  <div className="results-header">
    <h2>Query Output</h2>
    <span className={`output-status ${status.toLowerCase()}`}>
      {status}
    </span>
  </div>
  <pre>{result}</pre>
</div>

{/* SQL Errors Section */}
<div className="results-section">
  <div className="results-header">
    <h2>SQL Errors</h2>
    <button
      className="run-btn"
      onClick={fetchSqlErrors}
      disabled={isRunning}
    >
      Refresh Errors
    </button>
  </div>

  {sqlErrors.length === 0 ? (
    <p>No SQL errors found.</p>
  ) : (
    sqlErrors.map((error) => (
      <div key={error.eventId} className="sql-error-item">
        <p><strong>Operation:</strong> {error.operation}</p>
        <p><strong>Table:</strong> {error.tableName}</p>
        <p><strong>Message:</strong> {error.message}</p>
        <p><strong>SQL State:</strong> {error.sqlState}</p>
        <p><strong>Occurred At:</strong> {error.occurredAt}</p>
      </div>
    ))
  )}
</div>
</div>
</div>
);
}

export default SQLEditor;
