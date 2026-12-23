# SportSphere: Cloud-Based Sports Event Management and Ticketing Platform

## 1. Project Overview
**SportSphere** is a full-stack, cloud-native sports event management and ticketing platform built with **Python (Flask)**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **Amazon EC2**, and **AWS IAM Roles**. It supports both **Local Demo Mode** (persistent JSON storage inside `instance/demo_data.json` with simulated SNS notification logging) and **AWS Cloud Mode** (real DynamoDB tables and SNS fan-out using EC2 IAM instance profiles — zero hardcoded AWS credentials).

## 2. Problem Statement
As sports events grow in scale and complexity, managing registrations, ticket sales, and event logistics manually has become increasingly demanding and inefficient. Traditional local setups fail to handle peak match-day traffic, lack real-time notifications, and often suffer from security vulnerabilities or deployment bottlenecks. SportSphere solves this with a scalable Flask + AWS architecture that automates seat bookings, secures access via least-privilege IAM roles, and delivers instant notifications.

## 3. Key Features
- **Live Sports Event Explorer** — Filter by sport (Football, Cricket, Basketball, Tennis, Athletics, Motorsport, Badminton), city, status (`UPCOMING`, `FILLING_FAST`, `SOLD_OUT`, `CANCELLED`), search keyword, and sort order.
- **Tiered Stadium Ticketing & Seat Allocation** — Dynamic multi-tier pricing (VIP Skybox, Club Bowl, Upper Deck, General Admission), real-time seat counts, automatic convenience fee calculation, oversell protection, and deterministic seat labels.
- **Digital QR E-Ticket Passes** — Client-side inline SVG QR-style pass generation (zero external APIs), printable ticket vault, and tiered refund policy calculation on cancellations.
- **Team & Athlete Tournament Registration** — Coaches and players register squads for open tournaments with automatic waitlist handling and organizer approval workflows.
- **Organizer & Admin Command Center** — Analytics dashboard (estimated box office by sport, top events by occupancy, KPI strip), full Event CRUD with dynamic tier editor, Gate Check-In Scanner, Team Approval controls, Venue Directory management, SNS Broadcast composer, and AWS Cloud Health inspector.
- **Real-Time SNS Alert Pipeline** — Automatically dispatches notifications for bookings, cancellations, gate check-ins, low-inventory warnings (≤5 seats in a tier or ≥85% event occupancy), team approvals, event updates, and manual organizer broadcasts.
- **Role-Based Access Control (RBAC)** — Secure session auth with salted Werkzeug password hashing for `fan`, `organizer`, and `admin` roles.
- **Dual Persistence Modes** — Seamless switching between `LOCAL_DEMO` (persistent `instance/demo_data.json`) and `AWS` (`DynamoDB` + `SNS`).

## 4. Technology Stack
- **Backend:** Python 3.12, Flask, Werkzeug, Gunicorn
- **AWS SDK:** Boto3 / Botocore (default credential provider chain)
- **Frontend:** HTML5, CSS3 (responsive dark-stadium design system), Vanilla JavaScript
- **Cloud Database:** Amazon DynamoDB (6 tables)
- **Cloud Hosting:** Amazon EC2
- **Identity & Access:** AWS IAM Roles & EC2 Instance Profiles (least privilege)
- **Notifications:** Amazon SNS

## 5. Project Folder Structure
```text
Innoventrix/
├── app.py                      # Single-file Flask backend (routes, REST APIs, Boto3 & local store)
├── requirements.txt            # Python dependencies
├── .gitignore                  # Git ignore rules
├── .env.example                # Non-secret environment variable template
├── iam-policy.json             # Least-privilege AWS IAM policy for EC2 instance profile
├── README.md                   # Complete architecture & AWS deployment guide
├── templates/
│   ├── base.html               # Shared responsive layout & navigation
│   ├── index.html              # Landing page, stats ticker, marquee fixtures & AWS highlights
│   ├── events.html             # Searchable/filterable event explorer
│   ├── event_detail.html       # Event banner, tier selector, live booking panel & rosters
│   ├── my_tickets.html         # Digital QR ticket vault, refunds & personal SNS alerts
│   ├── teams.html              # Team & athlete tournament registration hub
│   ├── venues.html             # Stadium directory & admin add/delete venue modal
│   ├── organizer.html          # Organizer/Admin Command Center (analytics, CRUD, check-in, SNS)
│   ├── login.html              # Sign-in page with quick-fill demo accounts
│   └── register.html           # Account registration page
├── static/
│   ├── css/
│   │   └── style.css           # Modern dark-stadium responsive stylesheet
│   ├── js/
│   │   └── script.js           # API client, card renderer, toast system & SVG QR generator
│   └── images/
│       ├── logo.svg
│       ├── hero-arena.svg
│       └── sport-*.svg         # 7 local sport arena illustrations
└── instance/
    └── demo_data.json          # Persistent local demo store (auto-seeded on startup)
```

## 6. Application Architecture
```text
[ Spectator / Organizer Browser ]
               │
               ▼ (HTTPS / HTTP)
[ Amazon EC2 Instance: Gunicorn + Flask (app.py) ]
      │                     │
      │ IAM Instance Profile│ (Zero hardcoded keys; Boto3 default chain)
      ▼                     ▼
[ Amazon DynamoDB ]   [ Amazon SNS Topic ]
 (6 tables)            (Email / SMS / SQS Fan-Out)
```

In **Local Demo Mode**, `SportSphereDataStore` persists all collections atomically to `instance/demo_data.json` and logs simulated SNS publishes inside the same store so data survives restarts.

## 7. DynamoDB Table Design

| Table Name (Env Var) | Partition Key (PK) | Sort Key (SK) | Key Attributes |
|---|---|---|---|
| `SportSphere_Users` (`SPORTSPHERE_USERS_TABLE`) | `user_id` (S) | — | `email`, `full_name`, `phone`, `role`, `favorite_sport`, `password_hash`, `created_at` |
| `SportSphere_Venues` (`SPORTSPHERE_VENUES_TABLE`) | `venue_id` (S) | — | `name`, `city`, `state`, `capacity`, `surface_type`, `gates`, `facilities`, `address`, `description` |
| `SportSphere_Events` (`SPORTSPHERE_EVENTS_TABLE`) | `event_id` (S) | — | `title`, `sport`, `category`, `venue_id`, `venue_name`, `city`, `event_date`, `event_time`, `status`, `tiers`, `total_capacity`, `total_sold`, `registration_open`, `max_teams` |
| `SportSphere_Bookings` (`SPORTSPHERE_BOOKINGS_TABLE`) | `booking_id` (S) | `user_id` (S) | `event_id`, `tier_id`, `tier_name`, `quantity`, `unit_price`, `convenience_fee`, `total_amount`, `status`, `ticket_code`, `seat_numbers`, `refund_amount`, `checked_in_at`, `created_at` |
| `SportSphere_Teams` (`SPORTSPHERE_TEAMS_TABLE`) | `event_id` (S) | `team_id` (S) | `team_name`, `sport`, `captain_name`, `captain_email`, `contact_phone`, `roster_size`, `division`, `status`, `registered_by`, `notes`, `created_at` |
| `SportSphere_Notifications` (`SPORTSPHERE_NOTIFICATIONS_TABLE`) | `notification_id` (S) | `timestamp` (S) | `event_type`, `subject`, `message`, `recipient`, `event_id`, `channel`, `mode`, `status`, `message_id` |

### AWS CLI Commands to Create DynamoDB Tables
```bash
export AWS_REGION=us-east-1

aws dynamodb create-table --region $AWS_REGION --table-name SportSphere_Users \
  --attribute-definitions AttributeName=user_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name SportSphere_Venues \
  --attribute-definitions AttributeName=venue_id,AttributeType=S \
  --key-schema AttributeName=venue_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name SportSphere_Events \
  --attribute-definitions AttributeName=event_id,AttributeType=S \
  --key-schema AttributeName=event_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name SportSphere_Bookings \
  --attribute-definitions AttributeName=booking_id,AttributeType=S AttributeName=user_id,AttributeType=S \
  --key-schema AttributeName=booking_id,KeyType=HASH AttributeName=user_id,KeyType=RANGE --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name SportSphere_Teams \
  --attribute-definitions AttributeName=event_id,AttributeType=S AttributeName=team_id,AttributeType=S \
  --key-schema AttributeName=event_id,KeyType=HASH AttributeName=team_id,KeyType=RANGE --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name SportSphere_Notifications \
  --attribute-definitions AttributeName=notification_id,AttributeType=S AttributeName=timestamp,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH AttributeName=timestamp,KeyType=RANGE --billing-mode PAY_PER_REQUEST
```

## 8. IAM Role and Least-Privilege Policy
Attach an IAM Role (e.g., `SportSphere-EC2-Role`) to your EC2 instance via an **Instance Profile**. Attach the least-privilege policy included in [`iam-policy.json`](iam-policy.json), replacing `ACCOUNT_ID` and region as needed. Never embed `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in code, templates, or scripts.

## 9. Amazon SNS Topic Configuration
```bash
aws sns create-topic --region us-east-1 --name SportSphere-Alerts
aws sns subscribe --region us-east-1 \
  --topic-arn arn:aws:sns:us-east-1:ACCOUNT_ID:SportSphere-Alerts \
  --protocol email --notification-endpoint your-alerts@example.com
```
Confirm the subscription email sent by AWS, then set `SPORTSPHERE_SNS_TOPIC_ARN` to the topic ARN.

## 10. Local Installation Instructions
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 11. Running the Application Locally
```powershell
python app.py
```
Open `http://127.0.0.1:5000`.

### Demo Accounts (Local Demo Mode)
| Role | Email | Password |
|---|---|---|
| Fan / Spectator | `fan@sportsphere.cloud` | `Fan@2026` |
| Event Organizer | `organizer@sportsphere.cloud` | `Organizer@2026` |
| Platform Admin | `admin@sportsphere.cloud` | `Admin@2026` |

## 12. AWS EC2 Deployment Steps
1. Launch an **Amazon Linux 2023** or **Ubuntu 24.04** EC2 instance (`t3.small` or larger recommended).
2. Configure **Security Group** inbound rules: SSH (`22` from your IP), HTTP (`80` / `5000`), and HTTPS (`443` via load balancer or Nginx).
3. Attach the **`SportSphere-EC2-Role`** IAM Instance Profile (using `iam-policy.json`).
4. Create the 6 DynamoDB tables and SNS topic above.
5. Deploy code, install dependencies, and set non-secret environment variables:
   ```bash
   sudo dnf install -y python3-pip git   # or apt install -y python3-venv python3-pip
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt

   export SPORTSPHERE_MODE=aws
   export AWS_REGION=us-east-1
   export SPORTSPHERE_SNS_TOPIC_ARN=arn:aws:sns:us-east-1:ACCOUNT_ID:SportSphere-Alerts
   export SECRET_KEY=$(python3 -c "import secrets; print(secrets.token_hex(32))")

   gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
   ```
6. (Recommended) Run Gunicorn under `systemd` behind Nginx with TLS certificates.

## 13. Environment Variable Configuration
See [`.env.example`](.env.example). Only **non-secret** AWS configuration variables (`AWS_REGION`, table names, SNS topic ARN, `SPORTSPHERE_MODE`) are used.

## 14. Testing Instructions
1. Open `http://127.0.0.1:5000` and verify stats, marquee cards, and sport filter chips load.
2. Check `/api/health` returns `"status": "healthy"` and `"mode": "LOCAL_DEMO"`.
3. Sign in as Fan (`fan@sportsphere.cloud` / `Fan@2026`), open an event, book tickets, verify QR pass in `/my-tickets`, and verify simulated SNS notification appears.
4. Cancel a booking and verify seats return to inventory and refund amount is calculated.
5. Sign in as Organizer (`organizer@sportsphere.cloud` / `Organizer@2026`), open `/organizer`, create/edit an event, verify & check in a ticket code, approve a team registration, and dispatch an SNS broadcast.
6. Restart the Flask server and confirm newly created events, bookings, and SNS logs persist in `instance/demo_data.json`.
