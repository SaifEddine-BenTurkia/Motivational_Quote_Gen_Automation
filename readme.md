
# 📜 Motivational Quote Generator with Prefect Cloud

## 🎥 Demo Video

👉 [Watch the demo here](https://drive.google.com/file/d/1y7LlUKv2eASoX_4FBaKIEYiXyOpKsKM8/view?usp=sharing)

## 🚀 Overview

This project is an **AI-powered motivational quote generator** built with **Prefect 2.x**.
It fetches a random quote from the [API Ninjas Quotes API](https://api-ninjas.com/api/quotes), rephrases it into a motivational version using GPT-2 (with a rule-based fallback), and saves the result into a **Google Sheet** every day.

Key features:

* Prefect **flows** and **tasks** used throughout the pipeline.
* Deployment to **Prefect Cloud** with a dedicated workspace (`motivational-quotes`).
* Daily automation via Prefect scheduling.
* Automatic saving of quotes to Google Sheets (with local backup if Sheets fails).
* Prefect **Automations** configured in the Cloud UI (notifications, retries).

---

## 🧩 Project Structure

```
motivational_quote_gen/
│── motivational_quotes.py   # main Prefect flow + tasks
│── google-creds.json        # Google service account credentials (ignored in .git)
│── motivational_quotes_backup.txt  # fallback local storage
│── README.md
```

---

## ⚙️ Requirements

* Python 3.9+
* Libraries:

  ```bash
  pip install prefect gspread oauth2client transformers torch
  ```
* A [Google Cloud Service Account](https://cloud.google.com/iam/docs/service-accounts) with access to Google Sheets + Drive.

---

## 🔑 Setup

1. Clone the repo:

   ```bash
   git clone <your-repo-url>
   cd motivational_quote_gen
   ```

2. Create and activate a virtual environment:

   ```bash
   python -m venv venv
   source venv/bin/activate   # Linux/Mac
   venv\Scripts\activate      # Windows
   ```

3. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

4. Place your Google credentials file in the project root:

   ```
   google-creds.json
   ```

   Example format:

   ```json
   {
     "type": "service_account",
     "project_id": "your-project-id",
     "private_key_id": "xxxxxxxxxxxxxxxxxxxx",
     "private_key": "-----BEGIN PRIVATE KEY-----\n....\n-----END PRIVATE KEY-----\n",
     "client_email": "your-service-account@project-id.iam.gserviceaccount.com",
     "client_id": "1234567890",
     "auth_uri": "https://accounts.google.com/o/oauth2/auth",
     "token_uri": "https://oauth2.googleapis.com/token",
     "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
     "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/..."
   }
   ```

5. Share your Google Sheet (`Motivational quotes`) with the **client\_email** from the credentials.

---

## 🌐 Prefect Cloud Deployment

1. Log in:

   ```bash
   prefect cloud login --key <YOUR_API_KEY>
   ```

2. Set workspace:

   ```bash
   prefect cloud workspace set --workspace "your-username/motivational-quotes"
   ```

3. Build and apply deployment:

   ```bash
   prefect deployment build motivational_quotes.py:motivational_quote_flow -n "daily-quote" -q "default" --cron "0 9 * * *"
   prefect deployment apply motivational_quote_flow-deployment.yaml
   ```

4. Start an agent:

   ```bash
   prefect agent start -q "default"
   ```

✅ Your flow now runs daily and saves motivational quotes automatically.

---

## ⚡ Automations

Automations were configured in Prefect Cloud UI:

* **Failure Alerts** → notify when the flow fails.
* **Auto-Retry** → retry failed runs automatically.
* **Success Trigger** → optionally chain flows (e.g., push quotes to email or Twitter).

---

## 📊 Google Sheets Output

Quotes are stored in a sheet named **Motivational quotes** with timestamp:

| Timestamp           | Quote                                       |
| ------------------- | ------------------------------------------- |
| 2025-09-15 09:00:00 | Believe in your path — your time is now!    |
| 2025-09-16 09:00:00 | Success starts today — take the first step! |

---





