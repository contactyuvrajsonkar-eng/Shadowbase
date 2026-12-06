# ShadowBase Dashboard

A React-based dashboard for monitoring sandbox metrics and SQL errors from shadow traffic in real time.

## Features

- Dashboard overview and backend metrics
- Live backend connection status
- Real-time metric updates using Server-Sent Events (SSE)
- Live SQL error monitoring
- Search SQL errors by operation, table, message, or SQL state
- Filter SQL errors by operation
- Clear search and filter options
- Automatic dashboard retry handling for backend connection issues

## Technologies Used

- React
- Vite
- Java
- Spring Boot
- Node.js
- Docker
- Server-Sent Events (SSE)
- REST APIs

## How to Run the Dashboard

### Prerequisites

Make sure you have the following installed:

- Java
- Node.js and npm
- Docker Desktop
- Backend and frontend projects available locally

### 1. Start the Backend

Checkout the backend `Harsh_Deo` branch and open the backend project.

Run the following command in PowerShell:

```powershell
.\mvnw.cmd spring-boot:run
```

The backend runs at:

```text
http://localhost:8080
```

**Note:** Docker Desktop must be running because the backend uses Testcontainers.

### 2. Start the Frontend

Open a separate terminal in the frontend project directory.

Install dependencies if needed:

```bash
npm install
```

Start the development server:

```bash
npm run dev
```

Open the Vite URL shown in the terminal, normally:

```text
http://localhost:5173
```

### 3. Configure the Sandbox ID

Create a `.env` file inside the frontend project directory.

Add the following:

```env
VITE_SANDBOX_ID=sbx-001
```

Make sure the sandbox ID matches the sandbox you are using.

If you change the `.env` file after starting Vite, restart the frontend development server.

### 4. Check the Sandbox

Open PowerShell and run:

```powershell
Invoke-RestMethod -Uri "http://localhost:5173/api/v1/sandboxes/sbx-001"
```

### 5. Seed the Sandbox

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:5173/api/v1/sandboxes/sbx-001/seed" `
  -ContentType "application/json" `
  -Body '{"mode":"snapshot"}'
```

### 6. Start Replay

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:5173/api/v1/sandboxes/sbx-001/replay" `
  -ContentType "application/json" `
  -Body '{"action":"START"}'
```

### 7. Run a Schema Migration

To test SQL error monitoring, run:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:5173/api/v1/sandboxes/sbx-001/migrations" `
  -ContentType "application/json" `
  -Body '{"script":"ALTER TABLE orders DROP COLUMN status"}'
```

**Note:** This migration drops the `status` column from the `orders` table. Run it only when you intend to perform this demo migration.

## Dashboard Workflow

```text
Backend
   |
   v
Start Backend Server
   |
   v
Start Frontend Server
   |
   v
Configure Sandbox ID
   |
   v
Check Sandbox
   |
   v
Seed Sandbox
   |
   v
Start Replay
   |
   v
Run Schema Migration
   |
   v
Metrics API + SSE Connection
   |
   v
ShadowBase Dashboard
   |
   v
Live SQL Error Monitoring
```

## Dashboard API Integration

The frontend communicates with the backend through REST APIs and Server-Sent Events.

### Metrics API

```http
GET /api/v1/sandboxes/{sandboxId}/metrics
```

Used to retrieve sandbox metrics from the backend.

### Live Events API

```http
GET /api/v1/sandboxes/{sandboxId}/events
```

Uses Server-Sent Events (SSE) to receive live metric updates and SQL error events.

## Dashboard Pages

### Dashboard

Displays sandbox metrics, backend connection status, and live updates.

### Error Monitor

Displays SQL errors received from shadow traffic.

Features include:

- Recent SQL error details
- Operation information
- Table name
- Error message
- SQL state
- Search functionality
- Operation filters
- Clear Filters option

## Project Structure

```text
Shadowbase/
|
└── frontend/
    |
    └── src/
        |
        ├── features/
        |   └── dashboard/
        |       ├── Dashboard.jsx
        |       ├── ErrorMonitor.jsx
        |       ├── ErrorMonitor.css
        |       └── api.js
        |
        └── App.jsx
```

## Important Notes

- Start the backend before testing API requests.
- Keep Docker Desktop running.
- Make sure the frontend `.env` contains the correct sandbox ID.
- The frontend development server must be running when using the `localhost:5173` API commands.
- The frontend `/api` proxy must forward requests to the backend at `http://localhost:8080`.
- Keep both backend and frontend servers running while using the dashboard.

---

**Project: ShadowBase Dashboard**  
**Frontend: React + Vite**  
**Purpose: Real-time sandbox metrics and SQL error monitoring**