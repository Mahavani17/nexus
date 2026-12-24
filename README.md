# CraveCloud — Next-Gen Online Food Delivery Platform

A full-stack, cloud-native online food delivery web application built with **Python, Flask, Boto3, HTML5, CSS3, and JavaScript**, architected for **Amazon EC2, Amazon DynamoDB, AWS IAM Roles/Instance Profiles, and Amazon SNS**.

---

## 1. Project Overview

**CraveCloud** enables customers to discover partner kitchens, explore categorized menus, manage a live server-validated cart with promo codes, place orders with express checkout, track deliveries step by step, submit reviews, and receive real-time **Amazon SNS** alerts across every order lifecycle event.

Restaurant partners and administrators get a dedicated **Operations Console** for KPI monitoring, order status progression (automatically dispatching SNS notifications), full CRUD management of restaurants and menu items, stock toggling, and live AWS/IAM runtime diagnostics.

---

## 2. Problem Statement

Traditional food delivery prototypes frequently rely on static pages, fragile local databases, hardcoded credentials, and disconnected notification flows. Modern food ordering requires:

- Fast, resilient browsing and filtering across restaurants and menus.
- Real-time order lifecycle tracking with instant event-driven notifications to customers and kitchen teams.
- Scalable NoSQL persistence using managed cloud tables without server maintenance overhead.
- Zero-secret cloud security utilizing IAM Instance Profiles instead of hardcoded AWS access keys.
- Seamless local development and demonstration without requiring live AWS credentials.

CraveCloud solves these challenges by unifying Flask REST APIs, Boto3 AWS integrations, least-privilege IAM design, DynamoDB data modeling, SNS event publishing, and a persistent Local Demo Mode inside one clean, deployable architecture.

---

## 3. Key Features

- **Customer Experience**
  - Hero search, cuisine quick filters, Veg-only toggle, and sorting (rating, delivery time, price, fee).
  - Detailed restaurant pages with categorized menus, spice levels, calories, live veg filter, and sticky cart sidebar.
  - Persistent server-side cart with quantity steppers, cross-restaurant protection, and promo codes (`CLOUD20`, `FIRST50`, `FREEDEL`).
  - Express checkout with delivery details, payment selection (`UPI`, `Card`, `COD`), rider tip, and SNS alert opt-in.
  - Live 5-stage order tracking (`Placed` → `Confirmed` → `Preparing` → `Out for Delivery` → `Delivered`), cancellation for early orders, and one-click **Reorder**.
  - Customer reviews with dynamic rating recalculation and SNS partner notification.
- **Operations & Partner Console (`/admin`)**
  - Real-time KPI cards (revenue, active orders, average order value, restaurants, dishes, SNS alerts).
  - Order progression workflow triggering instant SNS notifications.
  - Full CRUD for Restaurants and Menu Items (create, edit, toggle sold-out, delete).
  - AWS & IAM status diagnostics panel and SNS connectivity test trigger.
- **Dual Runtime Modes**
  - **Local Demo Mode (`local` / fallback in `auto`)**: Uses persistent atomic JSON storage (`instance/demo_data.json`) and a realistic local SNS simulator.
  - **AWS Cloud Mode (`aws` / auto-detected via IAM)**: Uses **Amazon DynamoDB** for persistence and **Amazon SNS** for real notifications via Boto3's default credential provider chain.

---

## 4. Technology Stack

| Layer | Technology |
|---|---|
| Backend | Python 3.12, Flask 3.1, Gunicorn |
| AWS SDK | Boto3 / Botocore (default IAM credential chain) |
| Frontend | HTML5, CSS3, Vanilla JavaScript, Jinja2 |
| Cloud Database | Amazon DynamoDB (7 NoSQL tables + GSIs) |
| Cloud Hosting | Amazon EC2 (Linux + Gunicorn) |
| Access Management | AWS IAM Roles & EC2 Instance Profiles |
| Notifications | Amazon SNS (`Publish` with `MessageAttributes`) |
| Local Demo Persistence | Thread-safe JSON store (`instance/demo_data.json`) |

---

## 5. Project Folder Structure

```text
NEXUX 2/
├── app.py                     # Complete single-file Flask + Boto3 backend
├── requirements.txt           # Python dependencies
├── README.md                  # Full project & AWS deployment documentation
├── .gitignore                 # Git ignore rules
├── .env.example               # Non-secret environment variable template
│
├── aws/
│   ├── iam-policy.json        # Least-privilege IAM policy for EC2 Instance Profile
│   └── deploy-ec2.sh          # EC2 bootstrap & Gunicorn startup script
│
├── templates/
│   ├── base.html              # Shared navbar, mode badge, footer, toast container
│   ├── index.html             # Home hero, cuisines, featured kitchens, deals, trending dishes
│   ├── restaurants.html       # Filterable restaurant directory
│   ├── restaurant_detail.html # Categorized menu, sticky cart, reviews
│   ├── cart.html              # Cart management, promo codes & express checkout
│   ├── orders.html            # Order history with status filters
│   ├── order_detail.html      # Live 5-step tracker & per-order SNS log
│   ├── notifications.html     # Amazon SNS notification feed
│   ├── admin.html             # Operations & partner CRUD console + AWS status
│   └── auth.html              # Sign in, registration & demo quick-login
│
├── static/
│   ├── css/style.css          # Responsive warm coral/charcoal design system
│   ├── js/script.js           # REST API client, cart sync, modals & toasts
│   └── images/                # Custom crisp SVG food & hero visuals
│
└── instance/
    └── demo_data.json         # Auto-seeded persistent local demo database
```

---

## 6. Application Architecture

```text
[ Browser (HTML5 / CSS3 / JS) ]
              │
              ▼ HTTPS / REST API
[ Amazon EC2 — Flask + Gunicorn (app.py) ]
      │                     │
      │ IAM Instance Profile│ (Zero hardcoded credentials)
      ▼                     ▼
[ Amazon DynamoDB ]    [ Amazon SNS Topic ]
 (7 NoSQL Tables)       (Order & Review Alerts)
                              │
                              ▼
                     Email / SMS / Webhook
```

In **Local Demo Mode**, the same service layer transparently switches to `LocalJSONStore` (`instance/demo_data.json`) and records simulated SNS messages with realistic `MessageId`s and `MessageAttributes`.

---

## 7. DynamoDB Table Design

| Table Name | Partition Key (PK) | Sort Key (SK) | Global Secondary Index (GSI) | Purpose |
|---|---|---|---|---|
| `CraveCloud_Users` | `user_id` (S) | — | `email-index` (`email`) | Customers, partners, admins (hashed passwords) |
| `CraveCloud_Restaurants` | `restaurant_id` (S) | — | `cuisine-index` (`cuisine`) | Kitchen profiles, ratings, fees, areas |
| `CraveCloud_MenuItems` | `restaurant_id` (S) | `item_id` (S) | — | Dishes, prices, veg flags, stock status |
| `CraveCloud_Orders` | `order_id` (S) | — | `user_id-created_at-index` (`user_id`, `created_at`) | Orders, items, totals, status history |
| `CraveCloud_Reviews` | `restaurant_id` (S) | `review_id` (S) | — | Customer ratings & feedback |
| `CraveCloud_Notifications` | `notification_id` (S) | — | `order_id-created_at-index` (`order_id`, `created_at`) | Audit log of published/simulated SNS alerts |
| `CraveCloud_PromoCodes` | `code` (S) | — | — | Active discount & free-delivery codes |

### AWS CLI Table Creation Commands

```bash
export AWS_REGION=ap-south-1

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_Users \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"email-index","KeySchema":[{"AttributeName":"email","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_Restaurants \
  --attribute-definitions AttributeName=restaurant_id,AttributeType=S AttributeName=cuisine,AttributeType=S \
  --key-schema AttributeName=restaurant_id,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"cuisine-index","KeySchema":[{"AttributeName":"cuisine","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_MenuItems \
  --attribute-definitions AttributeName=restaurant_id,AttributeType=S AttributeName=item_id,AttributeType=S \
  --key-schema AttributeName=restaurant_id,KeyType=HASH AttributeName=item_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_Orders \
  --attribute-definitions AttributeName=order_id,AttributeType=S AttributeName=user_id,AttributeType=S AttributeName=created_at,AttributeType=S \
  --key-schema AttributeName=order_id,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"user_id-created_at-index","KeySchema":[{"AttributeName":"user_id","KeyType":"HASH"},{"AttributeName":"created_at","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_Reviews \
  --attribute-definitions AttributeName=restaurant_id,AttributeType=S AttributeName=review_id,AttributeType=S \
  --key-schema AttributeName=restaurant_id,KeyType=HASH AttributeName=review_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_Notifications \
  --attribute-definitions AttributeName=notification_id,AttributeType=S AttributeName=order_id,AttributeType=S AttributeName=created_at,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"order_id-created_at-index","KeySchema":[{"AttributeName":"order_id","KeyType":"HASH"},{"AttributeName":"created_at","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name CraveCloud_PromoCodes \
  --attribute-definitions AttributeName=code,AttributeType=S \
  --key-schema AttributeName=code,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

---

## 8. IAM Role & Permission Requirements

**Never hardcode AWS access keys or secret keys.**

1. Copy [`aws/iam-policy.json`](aws/iam-policy.json) and replace `REGION` and `ACCOUNT_ID` with your AWS region and 12-digit account ID.
2. Create an IAM policy named `CraveCloudLeastPrivilegePolicy` from that JSON.
3. Create an IAM Role for **EC2** named `CraveCloudEC2Role` and attach `CraveCloudLeastPrivilegePolicy`.
4. Attach `CraveCloudEC2Role` as the **IAM Instance Profile** on your EC2 instance.

Boto3 automatically discovers temporary rotating credentials via the EC2 Instance Metadata Service (IMDSv2).

---

## 9. Amazon SNS Topic Configuration

```bash
export AWS_REGION=ap-south-1

# Create standard SNS topic
aws sns create-topic --region $AWS_REGION --name CraveCloud-OrderNotifications

# Subscribe an email endpoint (confirm subscription in your inbox)
aws sns subscribe --region $AWS_REGION \
  --topic-arn arn:aws:sns:$AWS_REGION:<ACCOUNT_ID>:CraveCloud-OrderNotifications \
  --protocol email \
  --notification-endpoint your-email@example.com
```

Published event types: `USER_REGISTERED`, `ORDER_PLACED`, `ORDER_CONFIRMED`, `ORDER_PREPARING`, `ORDER_OUT_FOR_DELIVERY`, `ORDER_DELIVERED`, `ORDER_CANCELLED`, `REVIEW_SUBMITTED`, `TEST_NOTIFICATION`.

---

## 10. Local Installation & Execution

```powershell
# Create and activate virtual environment (Windows PowerShell)
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Install dependencies
pip install -r requirements.txt

# Run the application (auto-uses Local Demo Mode when no IAM role is present)
python app.py
```

Open **http://127.0.0.1:5000** in your browser.

### Demo Accounts

| Role | Email | Password |
|---|---|---|
| Customer | `customer@cravecloud.demo` | `Customer@123` |
| Partner | `partner@cravecloud.demo` | `Partner@123` |
| Admin | `admin@cravecloud.demo` | `Admin@123` |

---

## 11. Environment Variables (Non-Secret Only)

Copy `.env.example` to `.env` and customize:

- `APP_MODE`: `auto` (default), `local`, or `aws`
- `FLASK_SECRET_KEY`: Random secret string for session signing
- `PORT`: Server port (default `5000`)
- `AWS_REGION`: AWS region (default `ap-south-1`)
- `DYNAMODB_TABLE_*`: Names for the 7 DynamoDB tables
- `SNS_TOPIC_ARN`: Your Amazon SNS Topic ARN

> **Security Note:** Never add `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` to `.env`, source code, or frontend assets.

---

## 12. AWS EC2 Deployment Steps

1. Launch an Amazon Linux 2023 or Ubuntu 22.04+ EC2 instance (`t3.small` recommended).
2. Attach the `CraveCloudEC2Role` IAM Instance Profile.
3. Configure Security Group inbound rules: TCP `22` (your IP), TCP `80`/`443` (or `5000` for testing).
4. SSH into the instance, clone/upload this repository, and run:
   ```bash
   chmod +x aws/deploy-ec2.sh
   APP_MODE=aws ./aws/deploy-ec2.sh
   ```
5. Update `.env` with your `SNS_TOPIC_ARN`, `AWS_REGION`, and a strong `FLASK_SECRET_KEY`.
6. (Optional Production) Run Gunicorn as a `systemd` service behind Nginx with HTTPS (Let's Encrypt).

---

## 13. Testing Instructions

- **Health Check**: `GET /api/health` → confirms storage health and active mode (`local` or `aws`).
- **System Status**: `GET /api/system/status` → verifies DynamoDB table mappings, SNS mode, and zero hardcoded keys.
- **Customer Flow**: Search/filter on `/restaurants` → add items on `/restaurants/<id>` → apply `CLOUD20` on `/cart` → place order → verify order appears on `/orders/<order_id>` and SNS alert appears on `/notifications`.
- **Operations Flow**: Sign in as Admin on `/auth` → open `/admin` → advance order status → add/edit/delete a restaurant and menu item → trigger a test SNS notification.
- **Persistence**: Restart `app.py` and confirm newly created orders, reviews, restaurants, and SNS logs remain persisted in `instance/demo_data.json`.
