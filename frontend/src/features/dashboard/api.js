
const API_BASE_URL = "/api/v1";

export async function getMetrics(sandboxId) {
  const response = await fetch(
    `${API_BASE_URL}/sandboxes/${sandboxId}/metrics`
  );

  if (!response.ok) {
    throw new Error(`Metrics API failed: ${response.status}`);
  }

  return response.json();
}

// New function: Fetch existing SQL errors
export async function getSqlErrors(sandboxId, limit = 50) {
  const response = await fetch(
    `${API_BASE_URL}/sandboxes/${sandboxId}/errors?limit=${limit}`
  );

  if (!response.ok) {
    throw new Error(`SQL Errors API failed: ${response.status}`);
  }

  const data = await response.json();

  return data.items ?? [];
}

// Existing function: Keep this unchanged
export function connectToEvents(
  sandboxId,
  onMetrics,
  onSqlError,
  onError
) {
  const eventSource = new EventSource(
    `${API_BASE_URL}/sandboxes/${sandboxId}/events`
  );

  eventSource.addEventListener("metrics", (event) => {
    try {
      const data = JSON.parse(event.data);
      onMetrics(data);
    } catch (error) {
      onError?.(new Error("Invalid metrics event received."));
    }
  });

  eventSource.addEventListener("sql-error", (event) => {
    try {
      const data = JSON.parse(event.data);
      onSqlError?.(data);
    } catch (error) {
      onError?.(new Error("Invalid SQL error event received."));
    }
  });

  eventSource.onerror = () => {
    onError?.(new Error("Live activity connection lost."));
  };

  return eventSource;
}

export async function applyMigration(sandboxId, script) {
  const response = await fetch(
    `${API_BASE_URL}/sandboxes/${sandboxId}/migrations`,
    {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ script }),
    }
  );

  const data = await response.json();

  if (!response.ok) {
    throw new Error(
      data.message || `Migration failed: ${response.status}`
    );
  }

  return data;
}
