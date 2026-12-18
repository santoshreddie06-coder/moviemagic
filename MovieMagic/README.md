# Movie Magic: Smart Movie Ticket Booking System

A beginner-friendly cloud web application built with **Flask**, **boto3**, **Amazon DynamoDB**, **Amazon SNS**, **IAM Roles**, **Amazon EC2**, **Gunicorn**, and **Nginx**.

## Features

- **User Registration & Login**: Password hashing with Werkzeug (`generate_password_hash` / `check_password_hash`), Flask session management, server-side ownership checks, and CSRF protection.
- **Movie Search & Filtering**: Filter movies by **Location**, **Genre**, or title/theater keyword. Auto-seeds 8 synthetic movies on first run when the Movies table is empty.
- **Live Seat Availability & Booking**: Interactive `A1`–`D6` seat map with atomic DynamoDB conditional updates (`ConditionExpression`) to prevent double-booking the same seat.
- **Booking History**: View personal ticket reservations stored in DynamoDB (`MovieMagic_Bookings`).
- **Email Notifications via Amazon SNS**: Publishes booking confirmations to an Amazon SNS topic (with masked customer emails for shared-topic safety).

## Repository Structure

```text
MovieMagic/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   ├── movie.html
│   ├── bookings.html
│   └── error.html
├── app.py
├── requirements.txt
├── README.md
└── .gitignore
```

## AWS Resources Required (`us-east-1`)

1. **DynamoDB Tables** (On-demand capacity):
   - `MovieMagic_Users` — Partition key: `email` (String)
   - `MovieMagic_Movies` — Partition key: `movie_id` (String)
   - `MovieMagic_Bookings` — Partition key: `user_email` (String), Sort key: `booking_id` (String)
2. **Amazon SNS Standard Topic**:
   - `MovieMagicBookingConfirmations` with a confirmed Email subscription.
3. **IAM Role for EC2 (`MovieMagicEC2Role`)**:
   - Least-privilege policy allowing `GetItem`, `PutItem`, `UpdateItem`, `Query`, `Scan` on the three tables and `sns:Publish` on the SNS topic.
4. **Amazon EC2 Instance (`MovieMagic-WebServer`)**:
   - Amazon Linux 2023 (`t2.micro` or `t3.micro`) with `MovieMagicEC2Role` attached and Security Group allowing ports `22` (SSH) and `80` (HTTP) from your IP.

## Quick Setup & Run on EC2 (Amazon Linux 2023)

1. Install packages and clone your repository:

```bash
sudo dnf update -y
sudo dnf install -y git python3 python3-pip nginx
git clone https://github.com/<YOUR_USERNAME>/MovieMagic.git
cd MovieMagic
```

2. Create a virtual environment and install dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

3. Configure environment variables (replace `<ACCOUNT_ID>` with your 12-digit AWS account ID):

```bash
export AWS_REGION="us-east-1"
export USERS_TABLE="MovieMagic_Users"
export MOVIES_TABLE="MovieMagic_Movies"
export BOOKINGS_TABLE="MovieMagic_Bookings"
export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:<ACCOUNT_ID>:MovieMagicBookingConfirmations"
export FLASK_SECRET_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
```

4. Configure Nginx as a reverse proxy on port 80 (`/etc/nginx/nginx.conf`):

```bash
sudo cp /etc/nginx/nginx.conf /etc/nginx/nginx.conf.bak
sudo tee /etc/nginx/nginx.conf > /dev/null <<'EOF'
user nginx;
worker_processes auto;
error_log /var/log/nginx/error.log notice;
pid /run/nginx.pid;

events {
    worker_connections 1024;
}

http {
    include /etc/nginx/mime.types;
    default_type application/octet-stream;
    sendfile on;
    keepalive_timeout 65;

    server {
        listen 80 default_server;
        server_name _;

        location / {
            proxy_pass http://127.0.0.1:8000;
            proxy_set_header Host $host;
            proxy_set_header X-Real-IP $remote_addr;
            proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
            proxy_set_header X-Forwarded-Proto $scheme;
        }
    }
}
EOF
sudo nginx -t
sudo systemctl enable --now nginx
```

5. Start Gunicorn in the foreground:

```bash
gunicorn --workers 2 --bind 127.0.0.1:8000 app:app
```

Open `http://<EC2_PUBLIC_IP>` in your browser. Press `Ctrl+C` in the terminal to stop Gunicorn.

> **Security Note:** This student lab uses synthetic sample data over HTTP. Production applications should use HTTPS with an SSL/TLS certificate and per-user email delivery (such as Amazon SES) instead of a shared SNS topic.
