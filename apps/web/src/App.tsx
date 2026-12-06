import { useState } from "react";

const URLS = {
  payments: "http://localhost:3001",
  allocation: "http://localhost:3002",
  scoring: "http://localhost:3006",
  results: "http://localhost:3007",
  deptSim: "http://localhost:3010",
};

type Role = "candidate" | "admin" | "helpdesk" | "department";

const DEMO_USERS: { label: string; username: string; password: string; role: Role }[] = [
  { label: "Candidate (A-001)", username: "A-001", password: "demo-candidate", role: "candidate" },
  { label: "Admin (Controller)", username: "admin", password: "demo-admin", role: "admin" },
  { label: "Helpdesk", username: "helpdesk", password: "demo-helpdesk", role: "helpdesk" },
  { label: "Department (DEPT-A)", username: "DEPT-A", password: "demo-dept", role: "department" },
];

export default function App() {
  const [role, setRole] = useState<Role>("candidate");
  const [token, setToken] = useState<string>("");
  const [loggedUser, setLoggedUser] = useState<string>("Not signed in");
  const [username, setUsername] = useState("A-001");
  const [password, setPassword] = useState("demo-candidate");
  const [applicantId, setApplicantId] = useState("A-001");
  const [qrToken, setQrToken] = useState("");
  const [output, setOutput] = useState<string>("Sign in using a demo account or select an action.");

  async function login(u = username, p = password) {
    try {
      const res = await fetch(`${URLS.results}/auth/login`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ username: u, password: p }),
      });
      const data = await res.json();
      if (!res.ok) {
        setOutput(`Login failed (HTTP ${res.status}): ${JSON.stringify(data)}`);
        return;
      }
      setToken(data.token);
      setRole(data.role);
      setLoggedUser(`${data.sub} (${data.role})`);
      if (data.role === "candidate") setApplicantId(data.sub);
      setOutput(`Signed in as ${data.sub} (${data.role}) with HS256 JWT.`);
    } catch (err) {
      setOutput(`Login error: ${String(err)}`);
    }
  }

  async function callApi(url: string, init?: RequestInit) {
    try {
      const headers: Record<string, string> = {
        ...(init?.headers as Record<string, string> | undefined),
      };
      if (token) headers.authorization = `Bearer ${token}`;
      const res = await fetch(url, { ...init, headers });
      const text = await res.text();
      setOutput(`HTTP ${res.status}\n${text}`);
    } catch (err) {
      setOutput(`Error: ${String(err)}`);
    }
  }

  return (
    <div style={{ maxWidth: 920, margin: "24px auto", padding: 20, background: "#fff", borderRadius: 8, border: "1px solid #d0d7de" }}>
      <h1 style={{ marginTop: 0 }}>ParikshaHub Operations Portal</h1>

      <div style={{ padding: 12, marginBottom: 16, background: "#f6f8fa", borderRadius: 6, border: "1px solid #d0d7de" }}>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "center", marginBottom: 8 }}>
          <strong>Demo Login:</strong>
          {DEMO_USERS.map(d => (
            <button
              key={d.username}
              onClick={() => {
                setUsername(d.username);
                setPassword(d.password);
                login(d.username, d.password);
              }}
              style={{ padding: "4px 10px", cursor: "pointer" }}
            >
              {d.label}
            </button>
          ))}
          <span style={{ marginLeft: "auto", fontSize: 13 }}>Session: <strong>{loggedUser}</strong></span>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          <input value={username} onChange={e => setUsername(e.target.value)} placeholder="username" style={{ padding: 4 }} />
          <input type="password" value={password} onChange={e => setPassword(e.target.value)} placeholder="password" style={{ padding: 4 }} />
          <button onClick={() => login()}>Sign In</button>
        </div>
      </div>

      <div style={{ display: "flex", gap: 8, marginBottom: 16, flexWrap: "wrap" }}>
        {(["candidate", "admin", "helpdesk", "department"] as Role[]).map(r => (
          <button
            key={r}
            onClick={() => setRole(r)}
            style={{
              padding: "6px 14px",
              borderRadius: 6,
              border: "1px solid #0969da",
              background: role === r ? "#0969da" : "#fff",
              color: role === r ? "#fff" : "#0969da",
              cursor: "pointer",
              textTransform: "capitalize",
            }}
          >
            {r} View
          </button>
        ))}
      </div>

      {role === "candidate" && (
        <section style={{ display: "grid", gap: 10 }}>
          <div>
            <label>Applicant ID: </label>
            <input value={applicantId} onChange={e => setApplicantId(e.target.value)} style={{ padding: 6 }} />
          </div>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
            <button onClick={() => callApi(`${URLS.payments}/payments/${encodeURIComponent(applicantId)}`)}>
              Payment Status
            </button>
            <button onClick={() => callApi(`${URLS.allocation}/allocations/${encodeURIComponent(applicantId)}`)}>
              Centre Allocation
            </button>
            <button onClick={() => callApi(`${URLS.allocation}/admit-cards/${encodeURIComponent(applicantId)}`)}>
              Admit Card Status
            </button>
            <button onClick={() => callApi(`${URLS.results}/results/${encodeURIComponent(applicantId)}`)}>
              Lookup Published Result (Read Model)
            </button>
          </div>
          <div>
            <label>QR Token Check: </label>
            <input value={qrToken} onChange={e => setQrToken(e.target.value)} placeholder="qrToken" style={{ padding: 6 }} />
            <button
              onClick={() => callApi(`${URLS.allocation}/admit-cards/verify-qr?token=${encodeURIComponent(qrToken)}`)}
              style={{ marginLeft: 8 }}
            >
              Verify QR
            </button>
          </div>
        </section>
      )}

      {role === "admin" && (
        <section style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
          <button onClick={() => callApi(`${URLS.allocation}/admit-cards/progress`)}>Admit Card Progress</button>
          <button onClick={() => callApi(`${URLS.scoring}/scoring/readiness`)}>Publish Readiness</button>
          <button onClick={() => callApi(`${URLS.scoring}/review-queue`)}>Manual Review Queue</button>
          <button onClick={() => callApi(`${URLS.scoring}/alerts`)}>DLQ Alerts</button>
          <button onClick={() => callApi(`${URLS.scoring}/merit`)}>View Merit List</button>
          <button onClick={() => callApi(`${URLS.scoring}/merit/rebuild`, { method: "POST" })}>Rebuild Merit List</button>
        </section>
      )}

      {role === "helpdesk" && (
        <section style={{ display: "grid", gap: 10 }}>
          <div>
            <label>Lookup Applicant ID: </label>
            <input value={applicantId} onChange={e => setApplicantId(e.target.value)} style={{ padding: 6 }} />
          </div>
          <div style={{ display: "flex", gap: 8 }}>
            <button onClick={() => callApi(`${URLS.allocation}/admit-cards/${encodeURIComponent(applicantId)}`)}>
              Where Is My Admit Card?
            </button>
            <button onClick={() => callApi(`${URLS.results}/results/${encodeURIComponent(applicantId)}`)}>
              Explain Marks & Revisions
            </button>
          </div>
        </section>
      )}

      {role === "department" && (
        <section style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
          <button onClick={() => callApi(`${URLS.deptSim}/control`)}>Department Webhook Deliveries</button>
          <button onClick={() => callApi(`${URLS.scoring}/departments/deliver-pending`, { method: "POST" })}>
            Retry Pending Webhooks
          </button>
        </section>
      )}

      <pre style={{ marginTop: 16, padding: 12, background: "#0d1117", color: "#c9d1d9", borderRadius: 6, overflowX: "auto" }}>
        {output}
      </pre>
    </div>
  );
}
