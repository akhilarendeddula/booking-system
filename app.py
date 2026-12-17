"""Movie Magic - Smart Movie Ticket Booking System (Flask + AWS)."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
import json
import logging
import os
import secrets
import uuid

import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError
from flask import (
    Flask,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash


logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movie_magic")

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
)

# AWS Configuration (uses EC2 IAM Role MovieMagicEC2Role; no hardcoded AWS keys)
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "MovieMagicUsers")
MOVIES_TABLE_NAME = os.environ.get("DYNAMODB_MOVIES_TABLE", "MovieMagicMovies")
BOOKINGS_TABLE_NAME = os.environ.get("DYNAMODB_BOOKINGS_TABLE", "MovieMagicBookings")
BOOKINGS_USER_INDEX = os.environ.get("BOOKINGS_USER_INDEX", "UserBookingsIndex")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
SNS_AUTO_SUBSCRIBE = os.environ.get("SNS_AUTO_SUBSCRIBE", "false").lower() == "true"

SEAT_ROWS = ["A", "B", "C", "D", "E", "F"]
SEAT_COLS = list(range(1, 11))
VALID_SEATS = {f"{row}{col}" for row in SEAT_ROWS for col in SEAT_COLS}
MAX_SEATS_PER_BOOKING = 8

_aws_clients: dict[str, object] = {}


SAMPLE_MOVIES = [
    {
        "movie_id": "mov-001",
        "title": "Stellar Horizon",
        "genre": "Sci-Fi",
        "language": "English",
        "duration_mins": 148,
        "rating": 8.9,
        "price": 14.50,
        "certificate": "PG-13",
        "theater": "Movie Magic IMAX Downtown",
        "featured": True,
        "accent": "#38bdf8",
        "tagline": "Beyond the edge of the known universe.",
        "description": (
            "When a deep-space relay picks up a structured signal from an uncharted "
            "exoplanet, a crew of astronauts embarks on a high-stakes mission across "
            "wormhole space."
        ),
        "showtimes": [
            {"show_id": "s101", "date": "2026-12-18", "time": "14:30", "screen": "IMAX 1", "price": 14.50},
            {"show_id": "s102", "date": "2026-12-18", "time": "18:45", "screen": "IMAX 1", "price": 16.50},
            {"show_id": "s103", "date": "2026-12-19", "time": "21:15", "screen": "Dolby Atmos", "price": 16.50},
        ],
    },
    {
        "movie_id": "mov-002",
        "title": "Midnight Cipher",
        "genre": "Thriller",
        "language": "English",
        "duration_mins": 126,
        "rating": 8.4,
        "price": 12.00,
        "certificate": "R",
        "theater": "Movie Magic Central Plaza",
        "featured": True,
        "accent": "#f43f5e",
        "tagline": "Every keystroke leaves a trace.",
        "description": (
            "A former cryptanalyst is pulled back into service when a phantom syndicate "
            "hijacks the city's transit grid, leaving encrypted clues that point to her past."
        ),
        "showtimes": [
            {"show_id": "s201", "date": "2026-12-18", "time": "16:00", "screen": "Screen 3", "price": 12.00},
            {"show_id": "s202", "date": "2026-12-18", "time": "20:30", "screen": "Screen 3", "price": 13.50},
        ],
    },
    {
        "movie_id": "mov-003",
        "title": "Monsoon Rhapsody",
        "genre": "Drama",
        "language": "Hindi",
        "duration_mins": 139,
        "rating": 8.7,
        "price": 11.50,
        "certificate": "PG",
        "theater": "Movie Magic Heritage Luxe",
        "featured": True,
        "accent": "#f59e0b",
        "tagline": "Some melodies outlast the storm.",
        "description": (
            "Set in a coastal music conservatory, two rival composers collaborate on a "
            "restored symphony while navigating family expectations and personal ambition."
        ),
        "showtimes": [
            {"show_id": "s301", "date": "2026-12-18", "time": "15:15", "screen": "Luxe 2", "price": 11.50},
            {"show_id": "s302", "date": "2026-12-19", "time": "19:00", "screen": "Luxe 2", "price": 12.50},
        ],
    },
    {
        "movie_id": "mov-004",
        "title": "Neon Samurai",
        "genre": "Action",
        "language": "Japanese",
        "duration_mins": 132,
        "rating": 8.6,
        "price": 13.00,
        "certificate": "PG-13",
        "theater": "Movie Magic IMAX Downtown",
        "featured": False,
        "accent": "#a855f7",
        "tagline": "Honor forged in steel and light.",
        "description": (
            "In a rain-slicked metropolis of 2099, a disgraced blade smith teams up with "
            "an underground courier to dismantle a corporate monopoly."
        ),
        "showtimes": [
            {"show_id": "s401", "date": "2026-12-18", "time": "17:30", "screen": "Screen 5", "price": 13.00},
            {"show_id": "s402", "date": "2026-12-19", "time": "22:00", "screen": "Dolby Atmos", "price": 15.00},
        ],
    },
    {
        "movie_id": "mov-005",
        "title": "The Baker of Lyon",
        "genre": "Comedy",
        "language": "French",
        "duration_mins": 108,
        "rating": 7.9,
        "price": 10.50,
        "certificate": "G",
        "theater": "Movie Magic Central Plaza",
        "featured": False,
        "accent": "#10b981",
        "tagline": "A recipe for delightful chaos.",
        "description": (
            "When an eccentric pastry chef accidentally enters a national culinary "
            "championship, his neighborhood bands together to turn disaster into triumph."
        ),
        "showtimes": [
            {"show_id": "s501", "date": "2026-12-18", "time": "13:00", "screen": "Screen 2", "price": 10.50},
            {"show_id": "s502", "date": "2026-12-19", "time": "17:45", "screen": "Screen 2", "price": 11.50},
        ],
    },
    {
        "movie_id": "mov-006",
        "title": "Starlight Guardians",
        "genre": "Animation",
        "language": "English",
        "duration_mins": 102,
        "rating": 8.2,
        "price": 10.00,
        "certificate": "PG",
        "theater": "Movie Magic Family Plex",
        "featured": False,
        "accent": "#ec4899",
        "tagline": "Small heroes, galaxy-sized heart.",
        "description": (
            "A curious young inventor and her clockwork owl travel across floating cloud "
            "islands to return a fallen star before winter arrives."
        ),
        "showtimes": [
            {"show_id": "s601", "date": "2026-12-18", "time": "11:30", "screen": "Family 1", "price": 10.00},
            {"show_id": "s602", "date": "2026-12-18", "time": "15:00", "screen": "Family 1", "price": 10.00},
        ],
    },
]


# ---------------------------------------------------------------------------
# DynamoDB Serialization & AWS Client Helpers
# ---------------------------------------------------------------------------

def _from_dynamo(value):
    """Recursively convert DynamoDB Decimal values to int or float."""
    if isinstance(value, list):
        return [_from_dynamo(v) for v in value]
    if isinstance(value, dict):
        return {k: _from_dynamo(v) for k, v in value.items()}
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    return value


def _to_dynamo(value):
    """Recursively convert floats to Decimal for DynamoDB writes."""
    if isinstance(value, list):
        return [_to_dynamo(v) for v in value]
    if isinstance(value, dict):
        return {k: _to_dynamo(v) for k, v in value.items()}
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    return value


def _get_aws_resources() -> dict[str, object]:
    """Lazily initialize boto3 DynamoDB and SNS clients using the EC2 IAM role."""
    if "ddb_resource" not in _aws_clients:
        ddb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
        _aws_clients["ddb_resource"] = ddb_resource
        _aws_clients["ddb_client"] = boto3.client("dynamodb", region_name=AWS_REGION)
        _aws_clients["sns_client"] = boto3.client("sns", region_name=AWS_REGION)
        _aws_clients["users_table"] = ddb_resource.Table(USERS_TABLE_NAME)
        _aws_clients["movies_table"] = ddb_resource.Table(MOVIES_TABLE_NAME)
        _aws_clients["bookings_table"] = ddb_resource.Table(BOOKINGS_TABLE_NAME)
        _aws_clients["serializer"] = TypeSerializer()
    return _aws_clients


def _serialize_item(item: dict) -> dict:
    """Serialize a Python dict into DynamoDB low-level AttributeValue format."""
    serializer = _get_aws_resources()["serializer"]
    dynamo_ready = _to_dynamo(item)
    return {k: serializer.serialize(v) for k, v in dynamo_ready.items()}


# ---------------------------------------------------------------------------
# DynamoDB & SNS Data Access Layer
# ---------------------------------------------------------------------------

class SeatConflictError(Exception):
    """Raised when one or more selected seats were already booked."""


class DuplicateUserError(Exception):
    """Raised when registering an email that already exists."""


def get_user_by_email(email: str) -> dict | None:
    email = email.strip().lower()
    users_table = _get_aws_resources()["users_table"]
    resp = users_table.get_item(Key={"email": email})
    item = resp.get("Item")
    return _from_dynamo(item) if item else None


def create_user(name: str, email: str, password: str) -> dict:
    email = email.strip().lower()
    now_iso = datetime.now(timezone.utc).isoformat()
    user_item = {
        "email": email,
        "user_id": f"usr-{uuid.uuid4().hex[:12]}",
        "name": name.strip(),
        "password_hash": generate_password_hash(password),
        "created_at": now_iso,
    }

    users_table = _get_aws_resources()["users_table"]
    try:
        users_table.put_item(
            Item=_to_dynamo(user_item),
            ConditionExpression="attribute_not_exists(email)",
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            raise DuplicateUserError("An account with this email already exists.") from exc
        raise

    if SNS_AUTO_SUBSCRIBE and SNS_TOPIC_ARN:
        subscribe_user_email_sns(email)

    return user_item


def subscribe_user_email_sns(email: str) -> None:
    """Subscribe a user's email to SNS with a subscription filter policy."""
    if not SNS_TOPIC_ARN:
        return
    try:
        sns = _get_aws_resources()["sns_client"]
        filter_policy = json.dumps({
            "user_email": [email],
            "event_type": ["BOOKING_CONFIRMED"],
        })
        sns.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=email,
            Attributes={"FilterPolicy": filter_policy},
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning("SNS subscription failed for %s: %s", email, exc)


def list_movies() -> list[dict]:
    movies_table = _get_aws_resources()["movies_table"]
    items = []
    scan_kwargs: dict = {}
    while True:
        resp = movies_table.scan(**scan_kwargs)
        items.extend(_from_dynamo(resp.get("Items", [])))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key
    return sorted(items, key=lambda m: (not m.get("featured", False), -float(m.get("rating", 0))))


def get_movie(movie_id: str) -> dict | None:
    movies_table = _get_aws_resources()["movies_table"]
    resp = movies_table.get_item(Key={"movie_id": movie_id})
    item = resp.get("Item")
    return _from_dynamo(item) if item else None


def get_occupied_seats(movie_id: str, show_id: str) -> set[str]:
    show_pk = f"SHOW#{movie_id}#{show_id}"
    bookings_table = _get_aws_resources()["bookings_table"]
    occupied: set[str] = set()
    query_kwargs = {
        "KeyConditionExpression": Key("PK").eq(show_pk) & Key("SK").begins_with("SEAT#"),
        "ProjectionExpression": "seat_id",
    }
    while True:
        resp = bookings_table.query(**query_kwargs)
        for item in resp.get("Items", []):
            if "seat_id" in item:
                occupied.add(item["seat_id"])
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        query_kwargs["ExclusiveStartKey"] = last_key
    return occupied


def create_booking_transaction(
    user_email: str,
    user_name: str,
    movie: dict,
    showtime: dict,
    seats: list[str],
) -> tuple[dict, bool]:
    """Atomically reserve seats and create the booking summary record in DynamoDB."""
    booking_id = f"MM-{uuid.uuid4().hex[:8].upper()}"
    now_iso = datetime.now(timezone.utc).isoformat()
    seat_price = float(showtime.get("price", movie.get("price", 12.0)))
    total_amount = round(seat_price * len(seats), 2)
    show_pk = f"SHOW#{movie['movie_id']}#{showtime['show_id']}"

    booking_summary = {
        "PK": f"BOOKING#{booking_id}",
        "SK": "META",
        "booking_id": booking_id,
        "user_email": user_email,
        "user_name": user_name,
        "movie_id": movie["movie_id"],
        "movie_title": movie["title"],
        "theater": movie.get("theater", "Movie Magic Cinema"),
        "show_id": showtime["show_id"],
        "show_date": showtime["date"],
        "show_time": showtime["time"],
        "screen": showtime["screen"],
        "seats": seats,
        "seat_price": seat_price,
        "total_amount": total_amount,
        "status": "CONFIRMED",
        "created_at": now_iso,
    }

    ddb_client = _get_aws_resources()["ddb_client"]
    transact_items = []

    for seat in seats:
        seat_item = {
            "PK": show_pk,
            "SK": f"SEAT#{seat}",
            "seat_id": seat,
            "booking_id": booking_id,
            "user_email": user_email,
            "movie_id": movie["movie_id"],
            "show_id": showtime["show_id"],
            "status": "CONFIRMED",
            "created_at": now_iso,
        }
        transact_items.append(
            {
                "Put": {
                    "TableName": BOOKINGS_TABLE_NAME,
                    "Item": _serialize_item(seat_item),
                    "ConditionExpression": "attribute_not_exists(PK)",
                }
            }
        )

    transact_items.append(
        {
            "Put": {
                "TableName": BOOKINGS_TABLE_NAME,
                "Item": _serialize_item(booking_summary),
                "ConditionExpression": "attribute_not_exists(PK)",
            }
        }
    )

    try:
        ddb_client.transact_write_items(TransactItems=transact_items)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
            raise SeatConflictError(
                "One or more selected seats were just booked by another guest. Please select different seats."
            ) from exc
        raise

    notification_sent = publish_booking_notification(booking_summary)
    return booking_summary, notification_sent


def publish_booking_notification(booking: dict) -> bool:
    """Publish a booking confirmation event to Amazon SNS with email filter attributes."""
    if not SNS_TOPIC_ARN:
        return False

    message = (
        f"Hello {booking['user_name']},\n\n"
        f"Your Movie Magic ticket booking is CONFIRMED!\n\n"
        f"Booking Reference: {booking['booking_id']}\n"
        f"Movie: {booking['movie_title']}\n"
        f"Theater: {booking['theater']} ({booking['screen']})\n"
        f"Date & Time: {booking['show_date']} at {booking['show_time']}\n"
        f"Seats: {', '.join(booking['seats'])}\n"
        f"Total Paid: ${booking['total_amount']:.2f}\n\n"
        f"Enjoy the show!\nMovie Magic"
    )

    try:
        sns = _get_aws_resources()["sns_client"]
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f"Movie Magic Confirmation: {booking['movie_title']} ({booking['booking_id']})",
            Message=message,
            MessageAttributes={
                "user_email": {
                    "DataType": "String",
                    "StringValue": booking["user_email"],
                },
                "event_type": {
                    "DataType": "String",
                    "StringValue": "BOOKING_CONFIRMED",
                },
            },
        )
        return True
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Failed to publish SNS notification for %s: %s", booking["booking_id"], exc)
        return False


def get_booking(booking_id: str) -> dict | None:
    bookings_table = _get_aws_resources()["bookings_table"]
    resp = bookings_table.get_item(Key={"PK": f"BOOKING#{booking_id}", "SK": "META"})
    item = resp.get("Item")
    return _from_dynamo(item) if item else None


def list_user_bookings(user_email: str) -> list[dict]:
    bookings_table = _get_aws_resources()["bookings_table"]
    items = []
    query_kwargs = {
        "IndexName": BOOKINGS_USER_INDEX,
        "KeyConditionExpression": Key("user_email").eq(user_email),
        "ScanIndexForward": False,
    }
    while True:
        resp = bookings_table.query(**query_kwargs)
        items.extend(_from_dynamo(resp.get("Items", [])))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        query_kwargs["ExclusiveStartKey"] = last_key
    return items


def seed_sample_movies() -> int:
    """Insert sample movies into DynamoDB MovieMagicMovies table."""
    movies_table = _get_aws_resources()["movies_table"]
    for movie in SAMPLE_MOVIES:
        movies_table.put_item(Item=_to_dynamo(movie))
    return len(SAMPLE_MOVIES)


# ---------------------------------------------------------------------------
# Auth & Request Helpers
# ---------------------------------------------------------------------------

def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if "user_email" not in session:
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def _safe_next_url(next_url: str | None) -> str | None:
    if next_url and next_url.startswith("/") and not next_url.startswith("//"):
        return next_url
    return None


def _find_showtime(movie: dict, show_id: str) -> dict | None:
    for show in movie.get("showtimes", []):
        if show.get("show_id") == show_id:
            return show
    return None


@app.context_processor
def inject_globals():
    return {
        "current_user": {
            "email": session.get("user_email"),
            "name": session.get("user_name"),
        }
        if "user_email" in session
        else None,
    }


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/")
def home():
    try:
        movies = list_movies()
    except Exception as exc:
        logger.exception("Error loading movies on home page")
        movies = []
        flash(f"Unable to load movies from DynamoDB: {exc}", "error")

    featured = [m for m in movies if m.get("featured")] or movies[:3]
    genres = sorted({m.get("genre", "") for m in movies if m.get("genre")})
    return render_template(
        "home.html",
        featured_movies=featured[:4],
        all_movies_count=len(movies),
        genres=genres,
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    if "user_email" in session:
        return redirect(url_for("home"))

    if request.method == "POST":
        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm = request.form.get("confirm_password", "")

        if len(name) < 2:
            flash("Please enter your full name (at least 2 characters).", "error")
        elif "@" not in email or "." not in email.split("@")[-1]:
            flash("Please enter a valid email address.", "error")
        elif len(password) < 6:
            flash("Password must be at least 6 characters long.", "error")
        elif password != confirm:
            flash("Passwords do not match.", "error")
        else:
            try:
                user = create_user(name=name, email=email, password=password)
                session["user_email"] = user["email"]
                session["user_name"] = user["name"]
                session["user_id"] = user["user_id"]
                flash("Account created! Welcome to Movie Magic.", "success")
                return redirect(url_for("movies"))
            except DuplicateUserError as exc:
                flash(str(exc), "error")
            except Exception as exc:
                logger.exception("Registration failed")
                flash(f"Registration failed: {exc}", "error")

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if "user_email" in session:
        return redirect(url_for("home"))

    next_url = _safe_next_url(request.args.get("next") or request.form.get("next"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Please enter both email and password.", "error")
        else:
            try:
                user = get_user_by_email(email)
                if user and check_password_hash(user["password_hash"], password):
                    session["user_email"] = user["email"]
                    session["user_name"] = user["name"]
                    session["user_id"] = user["user_id"]
                    flash(f"Welcome back, {user['name']}!", "success")
                    return redirect(next_url or url_for("movies"))
                flash("Invalid email or password.", "error")
            except Exception as exc:
                logger.exception("Login error")
                flash(f"Could not sign in: {exc}", "error")

    return render_template("login.html", next_url=next_url or "")


@app.route("/logout")
def logout():
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("home"))


@app.route("/movies")
def movies():
    query = request.args.get("q", "").strip()
    genre = request.args.get("genre", "").strip()
    language = request.args.get("language", "").strip()
    sort = request.args.get("sort", "rating").strip()

    try:
        all_movies = list_movies()
    except Exception as exc:
        logger.exception("Error listing movies")
        all_movies = []
        flash(f"Unable to fetch movies: {exc}", "error")

    genres = sorted({m.get("genre", "") for m in all_movies if m.get("genre")})
    languages = sorted({m.get("language", "") for m in all_movies if m.get("language")})

    filtered = all_movies
    if query:
        q_low = query.lower()
        filtered = [
            m
            for m in filtered
            if q_low in m.get("title", "").lower()
            or q_low in m.get("description", "").lower()
            or q_low in m.get("genre", "").lower()
            or q_low in m.get("theater", "").lower()
        ]
    if genre:
        filtered = [m for m in filtered if m.get("genre", "").lower() == genre.lower()]
    if language:
        filtered = [m for m in filtered if m.get("language", "").lower() == language.lower()]

    if sort == "price_asc":
        filtered.sort(key=lambda m: float(m.get("price", 0)))
    elif sort == "price_desc":
        filtered.sort(key=lambda m: float(m.get("price", 0)), reverse=True)
    elif sort == "title":
        filtered.sort(key=lambda m: m.get("title", "").lower())
    else:
        filtered.sort(key=lambda m: float(m.get("rating", 0)), reverse=True)

    return render_template(
        "movies.html",
        movies=filtered,
        genres=genres,
        languages=languages,
        filters={"q": query, "genre": genre, "language": language, "sort": sort},
    )


@app.route("/movies/<movie_id>")
def movie_detail(movie_id: str):
    try:
        movie = get_movie(movie_id)
    except Exception as exc:
        logger.exception("Error loading movie %s", movie_id)
        flash(f"Error loading movie details: {exc}", "error")
        return redirect(url_for("movies"))

    if not movie:
        flash("Movie not found.", "error")
        return redirect(url_for("movies"))

    total_seats = len(VALID_SEATS)
    showtimes_with_availability = []
    for show in movie.get("showtimes", []):
        try:
            occupied_count = len(get_occupied_seats(movie_id, show["show_id"]))
        except Exception:
            occupied_count = 0
        show_copy = dict(show)
        show_copy["available_seats"] = max(0, total_seats - occupied_count)
        show_copy["total_seats"] = total_seats
        showtimes_with_availability.append(show_copy)

    return render_template(
        "movie_detail.html",
        movie=movie,
        showtimes=showtimes_with_availability,
    )


@app.route("/book/<movie_id>/<show_id>", methods=["GET", "POST"])
@login_required
def seat_booking(movie_id: str, show_id: str):
    try:
        movie = get_movie(movie_id)
    except Exception as exc:
        logger.exception("Error loading movie for booking")
        flash(f"Unable to load movie: {exc}", "error")
        return redirect(url_for("movies"))

    if not movie:
        flash("Movie not found.", "error")
        return redirect(url_for("movies"))

    showtime = _find_showtime(movie, show_id)
    if not showtime:
        flash("Selected showtime was not found.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if request.method == "POST":
        if request.is_json:
            payload = request.get_json(silent=True) or {}
            raw_seats = payload.get("seats", [])
        else:
            raw_seats_str = request.form.get("selected_seats", "")
            raw_seats = [s.strip() for s in raw_seats_str.split(",") if s.strip()]

        seats = sorted({s.upper() for s in raw_seats if s.upper() in VALID_SEATS})

        if not seats:
            msg = "Please select at least one available seat."
            if request.is_json:
                return jsonify({"ok": False, "error": msg}), 400
            flash(msg, "error")
        elif len(seats) > MAX_SEATS_PER_BOOKING:
            msg = f"You can book up to {MAX_SEATS_PER_BOOKING} seats per transaction."
            if request.is_json:
                return jsonify({"ok": False, "error": msg}), 400
            flash(msg, "error")
        else:
            try:
                booking, sns_sent = create_booking_transaction(
                    user_email=session["user_email"],
                    user_name=session["user_name"],
                    movie=movie,
                    showtime=showtime,
                    seats=seats,
                )
                confirm_url = url_for(
                    "confirmation",
                    booking_id=booking["booking_id"],
                    notified="1" if sns_sent else "0",
                )
                if request.is_json:
                    return jsonify({"ok": True, "redirect_url": confirm_url, "booking": booking})
                return redirect(confirm_url)
            except SeatConflictError as exc:
                if request.is_json:
                    return jsonify({"ok": False, "error": str(exc)}), 409
                flash(str(exc), "error")
            except Exception as exc:
                logger.exception("Booking failed")
                err_msg = f"Booking failed: {exc}"
                if request.is_json:
                    return jsonify({"ok": False, "error": err_msg}), 500
                flash(err_msg, "error")

    try:
        occupied_seats = sorted(get_occupied_seats(movie_id, show_id))
    except Exception as exc:
        logger.exception("Failed fetching occupied seats")
        occupied_seats = []
        flash(f"Could not verify occupied seats: {exc}", "warning")

    return render_template(
        "seat_booking.html",
        movie=movie,
        showtime=showtime,
        seat_rows=SEAT_ROWS,
        seat_cols=SEAT_COLS,
        occupied_seats=occupied_seats,
        max_seats=MAX_SEATS_PER_BOOKING,
    )


@app.route("/booking/<booking_id>")
@login_required
def confirmation(booking_id: str):
    try:
        booking = get_booking(booking_id)
    except Exception as exc:
        logger.exception("Error loading confirmation %s", booking_id)
        flash(f"Unable to load booking confirmation: {exc}", "error")
        return redirect(url_for("my_bookings"))

    if not booking or booking.get("user_email") != session["user_email"]:
        flash("Booking not found.", "error")
        return redirect(url_for("my_bookings"))

    notified = request.args.get("notified") == "1"
    return render_template("confirmation.html", booking=booking, notified=notified)


@app.route("/my-bookings")
@login_required
def my_bookings():
    try:
        bookings = list_user_bookings(session["user_email"])
    except Exception as exc:
        logger.exception("Error loading user bookings")
        bookings = []
        flash(f"Unable to load booking history: {exc}", "error")

    return render_template("my_bookings.html", bookings=bookings)


@app.route("/health")
def health():
    return jsonify({"status": "ok", "app": "Movie Magic", "region": AWS_REGION})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Movie Magic Flask Application")
    parser.add_argument(
        "--seed",
        action="store_true",
        help="Seed sample movies into DynamoDB MovieMagicMovies and exit.",
    )
    args = parser.parse_args()

    if args.seed:
        count = seed_sample_movies()
        print(f"Seeded {count} sample movies into {MOVIES_TABLE_NAME}.")
    else:
        host = os.environ.get("FLASK_HOST", "0.0.0.0")
        port = int(os.environ.get("FLASK_PORT", "5000"))
        debug = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
        app.run(host=host, port=port, debug=debug)
