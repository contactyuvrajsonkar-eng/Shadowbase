# ShadowBase Dashboard
## How to Run the Dashboard
### Prerequisites
- Java installed
- Node.js installed
- Docker Desktop running
- Backend and frontend projects available locally
### 1. Start the Backend
Checkout the backend `Harsh_Deo` branch and open the backend project.
Run:
.\mvnw.cmd spring-boot:run
The backend runs on:
http://localhost:8080
Docker Desktop must be running because the backend uses Testcontainers.
### 2. Create a Sandbox
After the backend starts, create a sandbox:
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/sandboxes -ContentType "application/json" -Body '{"name":"Mid Review Test","sourceDatabase":"postgres"}'
The sandbox ID is used by the frontend.
### 3. Seed the Sandbox
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/sandboxes/sbx-001/seed -ContentType "application/json" -Body '{"mode":"snapshot"}'
### 4. Start Replay
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/sandboxes/sbx-001/replay -ContentType "application/json" -Body '{"action":"START"}'
### 5. Configure the Frontend
Create a `.env` file in the frontend project:
VITE_SANDBOX_ID=sbx-001
### 6. Start the Frontend
Open a separate terminal in the frontend project and run:
npm run dev
Open the Vite URL shown in the terminal, normally:
http://localhost:5173
The ShadowBase Dashboard should now open in the browser.

### Dashboard Flow
Backend
   ↓
Create Sandbox
   ↓
Seed Sandbox
   ↓
Start Replay
   ↓
Frontend uses VITE_SANDBOX_ID
   ↓
Metrics API + SSE
   ↓
ShadowBase Dashboard
### Dashboard API Connection
Metrics:
GET /api/v1/sandboxes/{sandboxId}/metrics
Live updates:
GET /api/v1/sandboxes/{sandboxId}/events
The dashboard displays backend metrics and receives live metric updates through SSE.