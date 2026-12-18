"""Movie Magic: Smart Movie Ticket Booking System.

Single-file Flask application integrated with Amazon DynamoDB (Users, Movies,
Bookings) and Amazon SNS (booking confirmation notifications) using IAM role
credentials via boto3.
"""

from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
import hmac
import logging
import os
import re
import secrets

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("moviemagic")

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
USERS_TABLE_NAME = os.environ.get("USERS_TABLE", "MovieMagic_Users")
MOVIES_TABLE_NAME = os.environ.get("MOVIES_TABLE", "MovieMagic_Movies")
BOOKINGS_TABLE_NAME = os.environ.get("BOOKINGS_TABLE", "MovieMagic_Bookings")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

SEAT_ROWS = ["A", "B", "C", "D"]
SEAT_COLS = [1, 2, 3, 4, 5, 6]
ALL_SEATS = [f"{row}{col}" for row in SEAT_ROWS for col in SEAT_COLS]
ALL_SEATS_SET = set(ALL_SEATS)
MAX_SEATS_PER_BOOKING = 6
EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

SAMPLE_MOVIES = [
    {
        "movie_id": "MOV-001",
        "title": "Cosmic Odyssey",
        "genre": "Sci-Fi",
        "location": "New York",
        "theater": "Empire Cinema - Screen 1",
        "showtime": "2026-12-20 19:30",
        "duration_mins": 138,
        "price": Decimal("14.50"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "A deep-space crew charts an uncharted wormhole to save a fading colony.",
    },
    {
        "movie_id": "MOV-002",
        "title": "Midnight Pursuit",
        "genre": "Action",
        "location": "New York",
        "theater": "Midtown Multiplex - Screen 3",
        "showtime": "2026-12-20 21:00",
        "duration_mins": 122,
        "price": Decimal("13.00"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "An undercover courier races across Manhattan before sunrise to stop a heist.",
    },
    {
        "movie_id": "MOV-003",
        "title": "Laugh Track",
        "genre": "Comedy",
        "location": "Los Angeles",
        "theater": "Sunset Star Theater - Screen 2",
        "showtime": "2026-12-21 18:15",
        "duration_mins": 105,
        "price": Decimal("12.00"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "Two rival podcast hosts accidentally book the same road trip across California.",
    },
    {
        "movie_id": "MOV-004",
        "title": "Starlight Express",
        "genre": "Animation",
        "location": "Los Angeles",
        "theater": "Hollywood Dome - Screen 4",
        "showtime": "2026-12-21 15:30",
        "duration_mins": 98,
        "price": Decimal("11.00"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "A curious young inventor builds a glowing train that travels through dream worlds.",
    },
    {
        "movie_id": "MOV-005",
        "title": "The Glass Harbor",
        "genre": "Drama",
        "location": "Chicago",
        "theater": "Lakefront Cinema - Screen 1",
        "showtime": "2026-12-22 20:00",
        "duration_mins": 129,
        "price": Decimal("13.50"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "A family-run lighthouse archive reveals decades of letters lost at sea.",
    },
    {
        "movie_id": "MOV-006",
        "title": "Neon Horizon",
        "genre": "Sci-Fi",
        "location": "Chicago",
        "theater": "Loop IMAX Hall - Screen 2",
        "showtime": "2026-12-22 22:00",
        "duration_mins": 144,
        "price": Decimal("15.00"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "In a rain-soaked megacity, an AI archivist uncovers memories that do not belong to her.",
    },
    {
        "movie_id": "MOV-007",
        "title": "Summit Rescue",
        "genre": "Action",
        "location": "Seattle",
        "theater": "Emerald Bay Cinema - Screen 1",
        "showtime": "2026-12-23 17:45",
        "duration_mins": 116,
        "price": Decimal("12.50"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "Mountain rangers brave a winter blizzard to reach stranded researchers on Mount Rainier.",
    },
    {
        "movie_id": "MOV-008",
        "title": "Coffee & Rain",
        "genre": "Comedy",
        "location": "Seattle",
        "theater": "Pike Street Playhouse - Screen 2",
        "showtime": "2026-12-23 19:15",
        "duration_mins": 102,
        "price": Decimal("11.50"),
        "total_seats": len(ALL_SEATS),
        "booked_seats": [],
        "description": "A neighborhood cafe owner enters a chaotic regional barista championship to save her shop.",
    },
]

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)

secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not secret_key:
    logger.warning(
        "FLASK_SECRET_KEY is not set; using a temporary runtime key. "
        "Set FLASK_SECRET_KEY in production so sessions stay consistent across Gunicorn workers."
    )
    secret_key = secrets.token_hex(32)

app.config.update(
    SECRET_KEY=secret_key,
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
)


# ---------------------------------------------------------------------------
# AWS Client Helpers (uses EC2 IAM role or standard AWS credential chain)
# ---------------------------------------------------------------------------

def get_dynamodb_resource():
    """Return a boto3 DynamoDB resource for the configured region."""
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def get_sns_client():
    """Return a boto3 SNS client for the configured region."""
    return boto3.client("sns", region_name=AWS_REGION)


def get_users_table():
    return get_dynamodb_resource().Table(USERS_TABLE_NAME)


def get_movies_table():
    return get_dynamodb_resource().Table(MOVIES_TABLE_NAME)


def get_bookings_table():
    return get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)


# ---------------------------------------------------------------------------
# Security, Validation & Template Helpers
# ---------------------------------------------------------------------------

def get_csrf_token() -> str:
    """Return the current session's CSRF token, creating one if absent."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals():
    """Expose CSRF helper and logged-in user metadata to all templates."""
    return {
        "csrf_token": get_csrf_token,
        "current_user_email": session.get("user_email"),
        "current_user_name": session.get("user_name"),
    }


@app.template_filter("currency")
def format_currency(value) -> str:
    """Format Decimal or numeric amounts as USD strings."""
    try:
        return f"${Decimal(str(value)):.2f}"
    except Exception:
        return "$0.00"


@app.before_request
def validate_csrf_on_write():
    """Require a valid session-bound CSRF token for state-changing requests."""
    if request.method in ("POST", "PUT", "PATCH", "DELETE"):
        expected = session.get("_csrf_token", "")
        provided = request.form.get("csrf_token", "")
        if not expected or not provided or not hmac.compare_digest(expected, provided):
            abort(400, description="Security check failed (invalid or missing CSRF token). Please reload and try again.")


def login_required(view_func):
    """Redirect unauthenticated visitors to the login page."""
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in to continue.", "info")
            return redirect(url_for("login", next=request.full_path.rstrip("?")))
        return view_func(*args, **kwargs)

    return wrapped


def _is_safe_redirect(target: str) -> bool:
    """Allow only local relative paths for post-login redirects."""
    return bool(target and target.startswith("/") and not target.startswith("//") and "\\" not in target)


def _mask_email(email: str) -> str:
    """Mask an email address before publishing to a shared SNS topic."""
    if "@" not in email:
        return "***"
    local, domain = email.split("@", 1)
    visible = local[0] if local else "*"
    return f"{visible}***@{domain}"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


# ---------------------------------------------------------------------------
# DynamoDB & SNS Operations
# ---------------------------------------------------------------------------

def seed_sample_movies_if_empty(movies_table) -> list[dict]:
    """Scan all movies and seed synthetic catalog data once if table is empty."""
    items = []
    scan_kwargs = {}
    while True:
        response = movies_table.scan(**scan_kwargs)
        items.extend(response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key

    if items:
        return items

    logger.info("Movies table '%s' is empty. Seeding sample movies.", MOVIES_TABLE_NAME)
    for movie in SAMPLE_MOVIES:
        try:
            movies_table.put_item(
                Item=movie,
                ConditionExpression="attribute_not_exists(movie_id)",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    response = movies_table.scan()
    return response.get("Items", [])


def _release_seats(movies_table, movie_id: str, seats_to_release: list[str]) -> None:
    """Best-effort rollback of reserved seats if booking persistence fails."""
    release_set = set(seats_to_release)
    for _ in range(3):
        try:
            movie = movies_table.get_item(Key={"movie_id": movie_id}).get("Item")
            if not movie:
                return
            current_booked = list(movie.get("booked_seats", []))
            updated_booked = [seat for seat in current_booked if seat not in release_set]
            movies_table.update_item(
                Key={"movie_id": movie_id},
                UpdateExpression="SET booked_seats = :updated",
                ConditionExpression="booked_seats = :expected",
                ExpressionAttributeValues={
                    ":updated": updated_booked,
                    ":expected": current_booked,
                },
            )
            return
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                continue
            logger.exception("Failed rolling back seats %s for movie %s", seats_to_release, movie_id)
            return


def _publish_booking_confirmation(booking: dict) -> tuple[str, str]:
    """Publish a non-sensitive booking summary to Amazon SNS.

    Returns a tuple of (notification_status, user_message).
    """
    if not SNS_TOPIC_ARN:
        logger.warning("SNS_TOPIC_ARN is not set; skipping email confirmation for %s.", booking["booking_id"])
        return (
            "SKIPPED",
            "Booking saved in DynamoDB, but SNS email confirmation was skipped because SNS_TOPIC_ARN is not configured.",
        )

    seats_display = ", ".join(booking["seats"])
    subject = f"Movie Magic Booking Confirmed: {booking['booking_id']}"[:100]
    message = (
        "Movie Magic - Booking Confirmation\n"
        "----------------------------------------\n"
        f"Booking ID : {booking['booking_id']}\n"
        f"Customer   : {booking['user_name']} ({_mask_email(booking['user_email'])})\n"
        f"Movie      : {booking['movie_title']}\n"
        f"Location   : {booking['location']}\n"
        f"Theater    : {booking['theater']}\n"
        f"Showtime   : {booking['showtime']}\n"
        f"Seats      : {seats_display} ({booking['seat_count']} ticket(s))\n"
        f"Total Paid : {format_currency(booking['total_price'])}\n"
        f"Status     : {booking['status']}\n"
        f"Booked At  : {booking['booked_at']}\n"
        "----------------------------------------\n"
        "Note: Sent via the shared Movie Magic Amazon SNS topic.\n"
        "No passwords or private payment details are included.\n"
    )

    try:
        sns = get_sns_client()
        response = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message=message,
        )
        logger.info(
            "Published SNS confirmation for booking %s (MessageId=%s).",
            booking["booking_id"],
            response.get("MessageId"),
        )
        return (
            "SENT",
            "Confirmation email sent to confirmed subscribers on the Movie Magic SNS topic.",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.exception("SNS publish failed for booking %s: %s", booking["booking_id"], exc)
        return (
            "FAILED",
            "Booking saved in DynamoDB, but SNS notification failed. Check SNS_TOPIC_ARN and IAM sns:Publish permission.",
        )


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/health", methods=["GET"])
def health():
    """Simple health-check endpoint for Gunicorn and Nginx verification."""
    return jsonify({"status": "ok", "service": "MovieMagic"}), 200


@app.route("/", methods=["GET"])
def index():
    """Home page: browse and search movies by location, genre, or keyword."""
    selected_location = request.args.get("location", "").strip()
    selected_genre = request.args.get("genre", "").strip()
    search_query = request.args.get("q", "").strip()

    movies = []
    locations = []
    genres = []
    db_error = None

    try:
        movies_table = get_movies_table()
        all_movies = seed_sample_movies_if_empty(movies_table)
        all_movies.sort(key=lambda m: (str(m.get("location", "")), str(m.get("title", ""))))

        locations = sorted({str(m.get("location", "")) for m in all_movies if m.get("location")})
        genres = sorted({str(m.get("genre", "")) for m in all_movies if m.get("genre")})

        for movie in all_movies:
            movie_loc = str(movie.get("location", ""))
            movie_genre = str(movie.get("genre", ""))
            movie_title = str(movie.get("title", ""))
            movie_theater = str(movie.get("theater", ""))

            if selected_location and movie_loc.lower() != selected_location.lower():
                continue
            if selected_genre and movie_genre.lower() != selected_genre.lower():
                continue
            if search_query:
                q_lower = search_query.lower()
                if q_lower not in movie_title.lower() and q_lower not in movie_theater.lower():
                    continue

            total = int(movie.get("total_seats", len(ALL_SEATS)))
            booked = len(movie.get("booked_seats", []))
            movie_copy = dict(movie)
            movie_copy["available_seats"] = max(0, total - booked)
            movies.append(movie_copy)
    except (ClientError, BotoCoreError) as exc:
        logger.exception("Failed loading movies from DynamoDB: %s", exc)
        db_error = (
            f"Unable to connect to DynamoDB table '{MOVIES_TABLE_NAME}' in region '{AWS_REGION}'. "
            "Verify that the table exists and your EC2 IAM role allows DynamoDB access."
        )

    return render_template(
        "index.html",
        movies=movies,
        locations=locations,
        genres=genres,
        selected_location=selected_location,
        selected_genre=selected_genre,
        search_query=search_query,
        db_error=db_error,
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new user account in DynamoDB."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    form_data = {"full_name": "", "email": ""}
    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")
        form_data = {"full_name": full_name, "email": email}

        if not full_name or len(full_name) < 2:
            flash("Please enter your full name (at least 2 characters).", "error")
            return render_template("register.html", form_data=form_data), 400
        if not EMAIL_REGEX.match(email):
            flash("Please enter a valid email address.", "error")
            return render_template("register.html", form_data=form_data), 400
        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "error")
            return render_template("register.html", form_data=form_data), 400
        if password != confirm_password:
            flash("Passwords do not match.", "error")
            return render_template("register.html", form_data=form_data), 400

        user_item = {
            "email": email,
            "full_name": full_name,
            "password_hash": generate_password_hash(password),
            "created_at": _utc_now_iso(),
        }

        try:
            get_users_table().put_item(
                Item=user_item,
                ConditionExpression="attribute_not_exists(email)",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                flash("An account with this email already exists. Please log in.", "error")
                return render_template("register.html", form_data=form_data), 409
            logger.exception("DynamoDB error during user registration: %s", exc)
            flash("Could not create account due to a database error. Check AWS setup.", "error")
            return render_template("register.html", form_data=form_data), 500
        except BotoCoreError as exc:
            logger.exception("AWS connection error during registration: %s", exc)
            flash("Could not connect to AWS DynamoDB.", "error")
            return render_template("register.html", form_data=form_data), 500

        session.clear()
        session["user_email"] = email
        session["user_name"] = full_name
        flash("Account created! Welcome to Movie Magic.", "success")
        return redirect(url_for("index"))

    return render_template("register.html", form_data=form_data)


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate an existing user against DynamoDB."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    next_url = request.args.get("next", "") or request.form.get("next", "")
    email = ""

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Please enter both email and password.", "error")
            return render_template("login.html", email=email, next_url=next_url), 400

        try:
            user = get_users_table().get_item(Key={"email": email}).get("Item")
        except (ClientError, BotoCoreError) as exc:
            logger.exception("DynamoDB error during login: %s", exc)
            flash("Could not verify credentials due to a database error.", "error")
            return render_template("login.html", email=email, next_url=next_url), 500

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "error")
            return render_template("login.html", email=email, next_url=next_url), 401

        session.clear()
        session["user_email"] = user["email"]
        session["user_name"] = user.get("full_name", user["email"])
        flash(f"Welcome back, {session['user_name']}!", "success")

        if _is_safe_redirect(next_url):
            return redirect(next_url)
        return redirect(url_for("index"))

    return render_template("login.html", email=email, next_url=next_url)


@app.route("/logout", methods=["POST"])
def logout():
    """Clear the user's session."""
    session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("index"))


@app.route("/movie/<movie_id>", methods=["GET"])
def movie_detail(movie_id: str):
    """Display movie details and live seat availability grid."""
    try:
        movie = get_movies_table().get_item(Key={"movie_id": movie_id}).get("Item")
    except (ClientError, BotoCoreError) as exc:
        logger.exception("Failed fetching movie %s: %s", movie_id, exc)
        flash("Unable to load movie details from DynamoDB.", "error")
        return redirect(url_for("index"))

    if not movie:
        abort(404, description="Movie not found.")

    booked_seats = set(movie.get("booked_seats", []))
    total_seats = int(movie.get("total_seats", len(ALL_SEATS)))
    available_count = max(0, total_seats - len(booked_seats))

    return render_template(
        "movie.html",
        movie=movie,
        seat_rows=SEAT_ROWS,
        seat_cols=SEAT_COLS,
        booked_seats=booked_seats,
        available_count=available_count,
        max_seats=MAX_SEATS_PER_BOOKING,
    )


@app.route("/book/<movie_id>", methods=["POST"])
@login_required
def book_tickets(movie_id: str):
    """Atomically reserve seats in DynamoDB, record booking, and notify via SNS."""
    raw_seats = request.form.getlist("seats")
    selected_seats = []
    seen = set()
    for seat in raw_seats:
        clean_seat = seat.strip().upper()
        if clean_seat in ALL_SEATS_SET and clean_seat not in seen:
            seen.add(clean_seat)
            selected_seats.append(clean_seat)

    if not selected_seats:
        flash("Please select at least one available seat.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if len(selected_seats) > MAX_SEATS_PER_BOOKING:
        flash(f"You can book at most {MAX_SEATS_PER_BOOKING} seats per transaction.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    movies_table = get_movies_table()
    bookings_table = get_bookings_table()

    try:
        movie = movies_table.get_item(Key={"movie_id": movie_id}).get("Item")
    except (ClientError, BotoCoreError) as exc:
        logger.exception("Failed fetching movie %s before booking: %s", movie_id, exc)
        flash("Could not reach DynamoDB to verify seat availability.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if not movie:
        abort(404, description="Movie not found.")

    already_booked = set(movie.get("booked_seats", []))
    conflicts = [s for s in selected_seats if s in already_booked]
    if conflicts:
        flash(f"Seat(s) {', '.join(conflicts)} are already booked. Please choose other seats.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    # Atomically append selected seats only if none of them were claimed concurrently.
    condition_parts = ["attribute_exists(movie_id)"]
    expr_values = {":new_seats": selected_seats, ":empty_list": []}
    for idx, seat in enumerate(selected_seats):
        placeholder = f":seat_{idx}"
        condition_parts.append(
            f"(attribute_not_exists(booked_seats) OR (NOT contains(booked_seats, {placeholder})))"
        )
        expr_values[placeholder] = seat

    try:
        movies_table.update_item(
            Key={"movie_id": movie_id},
            UpdateExpression="SET booked_seats = list_append(if_not_exists(booked_seats, :empty_list), :new_seats)",
            ConditionExpression=" AND ".join(condition_parts),
            ExpressionAttributeValues=expr_values,
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            flash("Sorry, one or more selected seats were just booked by someone else. Please try again.", "error")
            return redirect(url_for("movie_detail", movie_id=movie_id))
        logger.exception("Failed updating seats for movie %s: %s", movie_id, exc)
        flash("Could not reserve seats due to a database error.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))
    except BotoCoreError as exc:
        logger.exception("AWS error reserving seats for movie %s: %s", movie_id, exc)
        flash("Could not connect to AWS DynamoDB.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    booking_id = f"BK-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{secrets.token_hex(3).upper()}"
    unit_price = Decimal(str(movie.get("price", "0.00")))
    total_price = (unit_price * len(selected_seats)).quantize(Decimal("0.01"))

    booking_item = {
        "user_email": session["user_email"],
        "booking_id": booking_id,
        "user_name": session["user_name"],
        "movie_id": movie_id,
        "movie_title": movie.get("title", "Unknown Movie"),
        "location": movie.get("location", ""),
        "theater": movie.get("theater", ""),
        "showtime": movie.get("showtime", ""),
        "seats": selected_seats,
        "seat_count": len(selected_seats),
        "total_price": total_price,
        "status": "CONFIRMED",
        "notification_status": "PENDING",
        "booked_at": _utc_now_iso(),
    }

    try:
        bookings_table.put_item(
            Item=booking_item,
            ConditionExpression="attribute_not_exists(user_email) AND attribute_not_exists(booking_id)",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.exception("Failed persisting booking %s; rolling back seats.", booking_id)
        _release_seats(movies_table, movie_id, selected_seats)
        flash("Could not save booking record in DynamoDB. Your seats were released.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    notif_status, notif_msg = _publish_booking_confirmation(booking_item)
    try:
        bookings_table.update_item(
            Key={"user_email": session["user_email"], "booking_id": booking_id},
            UpdateExpression="SET notification_status = :status",
            ExpressionAttributeValues={":status": notif_status},
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Could not update notification_status for %s: %s", booking_id, exc)

    flash(
        f"Booking {booking_id} confirmed for seats {', '.join(selected_seats)}! {notif_msg}",
        "success" if notif_status == "SENT" else "info",
    )
    return redirect(url_for("my_bookings", highlight=booking_id))


@app.route("/bookings", methods=["GET"])
@login_required
def my_bookings():
    """Show booking history belonging strictly to the logged-in user."""
    user_email = session["user_email"]
    highlight_id = request.args.get("highlight", "").strip()
    bookings = []
    db_error = None

    try:
        bookings_table = get_bookings_table()
        query_kwargs = {"KeyConditionExpression": Key("user_email").eq(user_email)}
        while True:
            response = bookings_table.query(**query_kwargs)
            bookings.extend(response.get("Items", []))
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                break
            query_kwargs["ExclusiveStartKey"] = last_key
        bookings.sort(key=lambda b: str(b.get("booked_at", "")), reverse=True)
    except (ClientError, BotoCoreError) as exc:
        logger.exception("Failed querying bookings for %s: %s", user_email, exc)
        db_error = (
            f"Unable to load bookings from DynamoDB table '{BOOKINGS_TABLE_NAME}'. "
            "Check your IAM permissions and table configuration."
        )

    return render_template(
        "bookings.html",
        bookings=bookings,
        highlight_id=highlight_id,
        sns_configured=bool(SNS_TOPIC_ARN),
        db_error=db_error,
    )


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------

@app.errorhandler(400)
def handle_bad_request(err):
    return render_template("error.html", code=400, title="Bad Request", message=str(err.description)), 400


@app.errorhandler(404)
def handle_not_found(err):
    return render_template("error.html", code=404, title="Page Not Found", message=str(err.description)), 404


@app.errorhandler(500)
def handle_internal_error(err):
    return render_template(
        "error.html",
        code=500,
        title="Server Error",
        message="An unexpected error occurred. Check the application logs on EC2 for details.",
    ), 500


if __name__ == "__main__":
    # For local/lab testing only; use Gunicorn + Nginx on EC2.
    app.run(host="127.0.0.1", port=8000, debug=False)
