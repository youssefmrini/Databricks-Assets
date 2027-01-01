# Embed Databricks AI/BI Dashboards for External Users

Reference implementation for securely embedding a **Databricks AI/BI Dashboard** into an external web application using **Service Principal OAuth** and **user-scoped tokens** with `@databricks/aibi-client`.

> Reference documentation: [Embed dashboards for external users](https://docs.databricks.com/aws/en/dashboards/embedding/external-embed)

---

## How It Works

1. **User sign-in** — The external user authenticates with your application (`app.py`), and the frontend requests a dashboard embed config from `/api/dashboard/embed-config`.
2. **Service principal OAuth** — The Flask backend authenticates with Databricks using a Service Principal (`OAUTH_CLIENT_ID` / `OAUTH_SECRET`) to obtain an `all-apis` OAuth token from `/oidc/v1/token`.
3. **Scoped token metadata** — The backend calls `/api/2.0/lakeview/dashboards/{dashboard_id}/published/tokeninfo`, passing `external_viewer_id` and `external_value` (the signed-in user's identifier).
4. **User-scoped token minting** — The backend exchanges the `tokeninfo` payload at `/oidc/v1/token` for a tightly scoped viewer token.
5. **Row-level filtered rendering** — The frontend initializes `DatabricksDashboard` from `@databricks/aibi-client` with the scoped token. Dashboard queries filter rows dynamically with `__aibi_external_value`:

```sql
SELECT *
FROM sales
WHERE region = __aibi_external_value
```

---

## Contents

```text
embed-dashboard-aibi/
├── Generate Data.ipynb       # Sample dataset generator for the embedded dashboard
├── app.py                    # Flask backend: demo login + user-scoped token minting
├── app.yaml                  # Databricks Apps deployment configuration
├── .env.example              # Required environment variables template
├── requirements.txt          # Python dependencies
└── static/                   # Prebuilt frontend using @databricks/aibi-client
```

---

## Quickstart (Local)

```bash
cd embed-dashboard-aibi
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Fill in INSTANCE_URL, WORKSPACE_ID, DASHBOARD_ID, OAUTH_CLIENT_ID, OAUTH_SECRET
python app.py
```

> **Security note:** `ALLOWED_USERS` in `app.py` uses placeholder `example.com` demo users for walkthroughs. Replace it with your real identity provider (OIDC/SAML/Okta/Auth0) before deploying to production.
