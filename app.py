"""
SportSphere: Cloud-Based Sports Event Management and Ticketing Platform
=======================================================================
Single-file Flask backend supporting:
  - AWS Mode: Amazon DynamoDB + Amazon SNS via Boto3 default credential chain
              (IAM Roles / EC2 Instance Profiles - zero hardcoded credentials).
  - Local Demo Mode: Thread-safe persistent JSON storage in instance/demo_data.json
                     with simulated Amazon SNS notification logging.

All configuration uses non-secret environment variables.
"""

from __future__ import annotations

import copy
import datetime as dt
import functools
import json
import logging
import os
import re
import secrets
import threading
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    import boto3
    from boto3.dynamodb.conditions import Attr, Key
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    Attr = None
    Key = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception
    BOTO3_AVAILABLE = False


# =============================================================================
# Configuration & Constants
# =============================================================================

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DB_PATH = INSTANCE_DIR / "demo_data.json"

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] SportSphere: %(message)s",
)
logger = logging.getLogger("sportsphere")

# Non-secret AWS configuration (never hardcode access keys or secret keys)
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
REQUESTED_MODE = os.getenv("SPORTSPHERE_MODE", "auto").strip().lower()
SNS_TOPIC_ARN = os.getenv("SPORTSPHERE_SNS_TOPIC_ARN", "").strip()

TABLE_NAMES = {
    "users": os.getenv("SPORTSPHERE_USERS_TABLE", "SportSphere_Users"),
    "venues": os.getenv("SPORTSPHERE_VENUES_TABLE", "SportSphere_Venues"),
    "events": os.getenv("SPORTSPHERE_EVENTS_TABLE", "SportSphere_Events"),
    "bookings": os.getenv("SPORTSPHERE_BOOKINGS_TABLE", "SportSphere_Bookings"),
    "teams": os.getenv("SPORTSPHERE_TEAMS_TABLE", "SportSphere_Teams"),
    "notifications": os.getenv(
        "SPORTSPHERE_NOTIFICATIONS_TABLE", "SportSphere_Notifications"
    ),
}

CONVENIENCE_FEE_RATE = 0.05  # 5% platform fee
MAX_TICKETS_PER_BOOKING = 10
LOW_INVENTORY_TIER_THRESHOLD = 5
FILLING_FAST_OCCUPANCY_PCT = 80.0
LOW_INVENTORY_EVENT_PCT = 85.0

SPORT_IMAGE_MAP = {
    "Football": "/static/images/sport-football.svg",
    "Cricket": "/static/images/sport-cricket.svg",
    "Basketball": "/static/images/sport-basketball.svg",
    "Tennis": "/static/images/sport-tennis.svg",
    "Athletics": "/static/images/sport-athletics.svg",
    "Motorsport": "/static/images/sport-motorsport.svg",
    "Badminton": "/static/images/sport-badminton.svg",
}

VALID_SPORTS = list(SPORT_IMAGE_MAP.keys())
VALID_EVENT_STATUSES = {"UPCOMING", "FILLING_FAST", "SOLD_OUT", "COMPLETED", "CANCELLED"}
VALID_TEAM_STATUSES = {"PENDING", "APPROVED", "WAITLISTED", "REJECTED"}
VALID_ROLES = {"fan", "organizer", "admin"}

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
TIME_RE = re.compile(r"^\d{2}:\d{2}$")


# =============================================================================
# Utility Helpers
# =============================================================================


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def today_date() -> dt.date:
    return dt.date.today()


def future_date_str(days_ahead: int) -> str:
    return (today_date() + dt.timedelta(days=days_ahead)).isoformat()


def parse_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def parse_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def to_dynamodb(obj: Any) -> Any:
    """Recursively convert Python floats into DynamoDB-compatible Decimal values."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    if isinstance(obj, dict):
        return {k: to_dynamodb(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_dynamodb(v) for v in obj]
    return obj


def from_dynamodb(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values into int/float for JSON serialization."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb(v) for v in obj]
    return obj


def compute_event_totals_and_status(event: Dict[str, Any]) -> Dict[str, Any]:
    """Recalculate event capacity, sold count, lowest price, and dynamic status."""
    tiers = event.get("tiers", [])
    total_cap = sum(max(0, parse_int(t.get("capacity", 0))) for t in tiers)
    total_sold = sum(max(0, parse_int(t.get("sold", 0))) for t in tiers)
    min_price = min((parse_float(t.get("price", 0)) for t in tiers), default=0.0)

    event["total_capacity"] = total_cap
    event["total_sold"] = total_sold
    event["available_seats"] = max(0, total_cap - total_sold)
    event["occupancy_pct"] = (
        round((total_sold / total_cap) * 100, 1) if total_cap > 0 else 0.0
    )
    event["min_price"] = round(min_price, 2)

    current_status = str(event.get("status", "UPCOMING")).upper()
    if current_status not in {"CANCELLED", "COMPLETED"}:
        if total_cap > 0 and total_sold >= total_cap:
            event["status"] = "SOLD_OUT"
        elif event["occupancy_pct"] >= FILLING_FAST_OCCUPANCY_PCT:
            event["status"] = "FILLING_FAST"
        else:
            event["status"] = "UPCOMING"
    return event


def sanitize_user(user: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Strip password hashes before returning user records to the client."""
    if not user:
        return None
    safe = copy.deepcopy(user)
    safe.pop("password_hash", None)
    return safe


def allocate_seat_numbers(tier_id: str, start_sold: int, qty: int) -> List[str]:
    """Generate deterministic stadium seat labels for a booking."""
    prefix = re.sub(r"[^A-Z0-9]", "", tier_id.upper())[:4] or "SEAT"
    seats = []
    for idx in range(start_sold + 1, start_sold + qty + 1):
        row_num = ((idx - 1) // 20) + 1
        seat_col = ((idx - 1) % 20) + 1
        row_letter = chr(65 + ((row_num - 1) % 26))
        seats.append(f"{prefix}-{row_letter}{seat_col:02d}")
    return seats


def calculate_refund(event_date_str: str, total_amount: float) -> Tuple[float, int]:
    """Compute refund amount and percentage based on days remaining before event."""
    try:
        ev_date = dt.date.fromisoformat(event_date_str)
        days_left = (ev_date - today_date()).days
    except ValueError:
        days_left = 7

    if days_left >= 7:
        pct = 100
    elif days_left >= 2:
        pct = 80
    elif days_left >= 0:
        pct = 50
    else:
        pct = 0
    return round(total_amount * (pct / 100.0), 2), pct


def generate_ticket_code(event_id: str) -> str:
    tag = re.sub(r"[^A-Z0-9]", "", event_id.upper())[-4:] or "EVT"
    rand = secrets.token_hex(3).upper()
    return f"SSP-{tag}-{rand}"


# =============================================================================
# Realistic Domain Seed Data (for Local Demo Mode)
# =============================================================================


def build_seed_data() -> Dict[str, Any]:
    now = utc_now_iso()

    users = [
        {
            "user_id": "usr-admin-01",
            "full_name": "Rohan Kulkarni",
            "email": "admin@sportsphere.cloud",
            "phone": "+91-9876500101",
            "role": "admin",
            "favorite_sport": "Cricket",
            "password_hash": generate_password_hash("Admin@2026"),
            "created_at": now,
        },
        {
            "user_id": "usr-org-01",
            "full_name": "Meera Nair",
            "email": "organizer@sportsphere.cloud",
            "phone": "+91-9876500202",
            "role": "organizer",
            "favorite_sport": "Football",
            "password_hash": generate_password_hash("Organizer@2026"),
            "created_at": now,
        },
        {
            "user_id": "usr-fan-01",
            "full_name": "Arjun Deshmukh",
            "email": "fan@sportsphere.cloud",
            "phone": "+91-9876500303",
            "role": "fan",
            "favorite_sport": "Football",
            "password_hash": generate_password_hash("Fan@2026"),
            "created_at": now,
        },
    ]

    venues = [
        {
            "venue_id": "ven-01",
            "name": "Apex International Stadium",
            "city": "Mumbai",
            "state": "Maharashtra",
            "capacity": 48000,
            "surface_type": "Hybrid Turf",
            "gates": "Gates A–H (QR Fast Lanes)",
            "facilities": ["Retractable Roof", "4K Scoreboard", "VIP Lounges", "Metro Link"],
            "address": "Marine Sports Precinct, Bandra Bay, Mumbai 400050",
            "description": "Flagship coastal arena hosting international football finals and night T20 thrillers.",
            "created_at": now,
        },
        {
            "venue_id": "ven-02",
            "name": "Horizon Cricket Oval",
            "city": "Bengaluru",
            "state": "Karnataka",
            "capacity": 38000,
            "surface_type": "Natural Bermuda Grass",
            "gates": "Gates 1–12",
            "facilities": ["Floodlight Towers", "Club Boxes", "Player Tunnel", "EV Parking"],
            "address": "MG Sports Avenue, Cubbon Sector, Bengaluru 560001",
            "description": "Electric bowl-shaped cricket venue known for high-scoring evening fixtures and roaring stands.",
            "created_at": now,
        },
        {
            "venue_id": "ven-03",
            "name": "Vertex Indoor Arena",
            "city": "Hyderabad",
            "state": "Telangana",
            "capacity": 14500,
            "surface_type": "Hardwood / Acrylic Pro Court",
            "gates": "North, East & South Concourses",
            "facilities": ["Climate Controlled", "Acoustic Dome", "Broadcast Suites", "Food Court"],
            "address": "Gachibowli Athletic Corridor, Hyderabad 500032",
            "description": "Multi-purpose championship indoor dome for pro basketball, tennis masters, and badminton opens.",
            "created_at": now,
        },
        {
            "venue_id": "ven-04",
            "name": "Velocity Street Circuit & Athletic Park",
            "city": "Chennai",
            "state": "Tamil Nadu",
            "capacity": 26000,
            "surface_type": "Mondo Track / FIA Grade Street Asphalt",
            "gates": "Paddock & Grandstand Gates 1–6",
            "facilities": ["Pit Lane Suites", "Fan Village", "Medical Hub", "Shuttle Bay"],
            "address": "Marina Harbourfront Drive, Chennai 600005",
            "description": "Iconic seaside motorsport circuit paired with an Olympic-grade athletics grandstand.",
            "created_at": now,
        },
    ]

    events = [
        {
            "event_id": "evt-football-01",
            "title": "Champions Cup Final: Mumbai Strikers vs Delhi United",
            "sport": "Football",
            "category": "League Final",
            "venue_id": "ven-01",
            "venue_name": "Apex International Stadium",
            "city": "Mumbai",
            "event_date": future_date_str(9),
            "event_time": "19:30",
            "status": "FILLING_FAST",
            "featured": True,
            "teams_summary": "Mumbai Strikers FC vs Delhi United SC",
            "description": "The season-deciding championship clash under the floodlights of Apex International Stadium. Experience live pre-match fan zone entertainment, drone light show, and contactless QR stadium entry.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Football"],
            "registration_open": True,
            "max_teams": 8,
            "tiers": [
                {
                    "tier_id": "VIP",
                    "name": "VIP Skybox Lounge",
                    "price": 185.0,
                    "capacity": 40,
                    "sold": 36,
                    "perks": "Hospitality buffet, pitch-view terrace, private Gate A",
                },
                {
                    "tier_id": "CLUB",
                    "name": "Club Lower Bowl",
                    "price": 85.0,
                    "capacity": 120,
                    "sold": 102,
                    "perks": "Midfield sightlines, cushioned seating, express F&B",
                },
                {
                    "tier_id": "UPPER",
                    "name": "Upper Deck West",
                    "price": 42.0,
                    "capacity": 180,
                    "sold": 146,
                    "perks": "Panoramic stadium view, jumbotron alignment",
                },
                {
                    "tier_id": "GEN",
                    "name": "Fan Zone Standing",
                    "price": 24.0,
                    "capacity": 160,
                    "sold": 134,
                    "perks": "High-energy supporters terrace behind north goal",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "event_id": "evt-cricket-01",
            "title": "Super T20 Derby: Bengaluru Blazers vs Chennai Kings",
            "sport": "Cricket",
            "category": "Premier T20",
            "venue_id": "ven-02",
            "venue_name": "Horizon Cricket Oval",
            "city": "Bengaluru",
            "event_date": future_date_str(14),
            "event_time": "19:00",
            "status": "UPCOMING",
            "featured": True,
            "teams_summary": "Bengaluru Blazers vs Chennai Kings",
            "description": "High-octane 20-over rivalry featuring fireworks, powerplay fan cams, and instant SNS match alerts. Gates open 2 hours prior to the toss.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Cricket"],
            "registration_open": True,
            "max_teams": 10,
            "tiers": [
                {
                    "tier_id": "PAV",
                    "name": "Corporate Pavilion Box",
                    "price": 150.0,
                    "capacity": 50,
                    "sold": 34,
                    "perks": "AC suite, complimentary dinner, VIP parking pass",
                },
                {
                    "tier_id": "EAST",
                    "name": "East Terrace Boundary",
                    "price": 68.0,
                    "capacity": 160,
                    "sold": 108,
                    "perks": "Prime boundary view, shaded canopy seating",
                },
                {
                    "tier_id": "GEN",
                    "name": "General Grandstand",
                    "price": 28.0,
                    "capacity": 240,
                    "sold": 136,
                    "perks": "Classic oval seating with clear scoreboard angle",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "event_id": "evt-basketball-01",
            "title": "Hoops Nations Semi-Final Doubleheader",
            "sport": "Basketball",
            "category": "National Playoffs",
            "venue_id": "ven-03",
            "venue_name": "Vertex Indoor Arena",
            "city": "Hyderabad",
            "event_date": future_date_str(6),
            "event_time": "18:00",
            "status": "FILLING_FAST",
            "featured": True,
            "teams_summary": "Deccan Dribblers, Pune Panthers & 2 more",
            "description": "Two back-to-back playoff thrillers on one ticket inside the climate-controlled Vertex Indoor Arena. Expect dunk showcases and half-time DJ sets.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Basketball"],
            "registration_open": True,
            "max_teams": 8,
            "tiers": [
                {
                    "tier_id": "COURT",
                    "name": "Courtside Baseline",
                    "price": 140.0,
                    "capacity": 30,
                    "sold": 26,
                    "perks": "Front-row hardwood seats, lounge access",
                },
                {
                    "tier_id": "LOWER",
                    "name": "Lower Arena Bowl",
                    "price": 55.0,
                    "capacity": 100,
                    "sold": 82,
                    "perks": "Mid-court elevation, clear shot-clock view",
                },
                {
                    "tier_id": "UPPER",
                    "name": "Balcony Tier",
                    "price": 22.0,
                    "capacity": 120,
                    "sold": 96,
                    "perks": "Elevated wide-angle game view",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "event_id": "evt-tennis-01",
            "title": "South Asia Grand Open — Singles Final",
            "sport": "Tennis",
            "category": "Masters Series",
            "venue_id": "ven-03",
            "venue_name": "Vertex Indoor Arena",
            "city": "Hyderabad",
            "event_date": future_date_str(21),
            "event_time": "16:30",
            "status": "UPCOMING",
            "featured": False,
            "teams_summary": "Top 2 Seeded Singles Finalists",
            "description": "Witness elite championship tennis on the fast acrylic pro court with Hawk-Eye line calling and acoustic roof ambiance.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Tennis"],
            "registration_open": True,
            "max_teams": 16,
            "tiers": [
                {
                    "tier_id": "ROYAL",
                    "name": "Royal Box",
                    "price": 125.0,
                    "capacity": 32,
                    "sold": 12,
                    "perks": "Center-court box, player lounge briefing",
                },
                {
                    "tier_id": "CLUB",
                    "name": "Club Side Court",
                    "price": 62.0,
                    "capacity": 100,
                    "sold": 45,
                    "perks": "Premium baseline sightline",
                },
                {
                    "tier_id": "STD",
                    "name": "Standard Tier",
                    "price": 29.0,
                    "capacity": 140,
                    "sold": 58,
                    "perks": "Great view of both service boxes",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "event_id": "evt-motorsport-01",
            "title": "Coastal E-Prix Night Race 2027",
            "sport": "Motorsport",
            "category": "Electric Grand Prix",
            "venue_id": "ven-04",
            "venue_name": "Velocity Street Circuit & Athletic Park",
            "city": "Chennai",
            "event_date": future_date_str(28),
            "event_time": "20:00",
            "status": "UPCOMING",
            "featured": False,
            "teams_summary": "11 Electric Racing Teams • 22 Drivers",
            "description": "Zero-emission open-wheel night racing along Marina Harbourfront with illuminated apex curbs, pit-lane walk passes, and live telemetry fan boards.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Motorsport"],
            "registration_open": True,
            "max_teams": 12,
            "tiers": [
                {
                    "tier_id": "PIT",
                    "name": "Paddock Club Suite",
                    "price": 240.0,
                    "capacity": 30,
                    "sold": 14,
                    "perks": "Pit-lane tour, driver meet-and-greet, gourmet dining",
                },
                {
                    "tier_id": "MAIN",
                    "name": "Start/Finish Grandstand",
                    "price": 95.0,
                    "capacity": 140,
                    "sold": 64,
                    "perks": "Direct grid view, huge LED timing screen",
                },
                {
                    "tier_id": "HAIRPIN",
                    "name": "Marina Hairpin Stand",
                    "price": 45.0,
                    "capacity": 180,
                    "sold": 78,
                    "perks": "High-action overtaking zone",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "event_id": "evt-athletics-01",
            "title": "National Track & Field Twilight Invitational",
            "sport": "Athletics",
            "category": "Championship Meet",
            "venue_id": "ven-04",
            "venue_name": "Velocity Street Circuit & Athletic Park",
            "city": "Chennai",
            "event_date": future_date_str(18),
            "event_time": "17:00",
            "status": "UPCOMING",
            "featured": False,
            "teams_summary": "100m, 400m Relay, Javelin & Long Jump Finals",
            "description": "Top national sprinters, jumpers, and relay squads battle for qualifying marks on the Mondo championship track.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Athletics"],
            "registration_open": True,
            "max_teams": 20,
            "tiers": [
                {
                    "tier_id": "FINISH",
                    "name": "Finish Line Tribune",
                    "price": 48.0,
                    "capacity": 80,
                    "sold": 22,
                    "perks": "Directly opposite 100m finish tape",
                },
                {
                    "tier_id": "GEN",
                    "name": "General Park Pass",
                    "price": 18.0,
                    "capacity": 200,
                    "sold": 65,
                    "perks": "Access to trackside and field-event zones",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "event_id": "evt-badminton-01",
            "title": "All-India Badminton Masters Open",
            "sport": "Badminton",
            "category": "Super 500 Tour",
            "venue_id": "ven-03",
            "venue_name": "Vertex Indoor Arena",
            "city": "Hyderabad",
            "event_date": future_date_str(4),
            "event_time": "15:00",
            "status": "SOLD_OUT",
            "featured": False,
            "teams_summary": "Men's, Women's & Mixed Doubles Finals",
            "description": "Electrifying smash rallies and championship point drama with sold-out capacity across all courtside decks.",
            "organizer_id": "usr-org-01",
            "image_url": SPORT_IMAGE_MAP["Badminton"],
            "registration_open": False,
            "max_teams": 16,
            "tiers": [
                {
                    "tier_id": "VIP",
                    "name": "Courtside Gold",
                    "price": 75.0,
                    "capacity": 40,
                    "sold": 40,
                    "perks": "Direct court-level view",
                },
                {
                    "tier_id": "STD",
                    "name": "Arena Seating",
                    "price": 25.0,
                    "capacity": 120,
                    "sold": 120,
                    "perks": "Unobstructed overhead shuttle visibility",
                },
            ],
            "created_at": now,
            "updated_at": now,
        },
    ]

    for ev in events:
        compute_event_totals_and_status(ev)

    bookings = [
        {
            "booking_id": "bk-demo-1001",
            "user_id": "usr-fan-01",
            "user_name": "Arjun Deshmukh",
            "user_email": "fan@sportsphere.cloud",
            "event_id": "evt-football-01",
            "event_title": "Champions Cup Final: Mumbai Strikers vs Delhi United",
            "event_date": future_date_str(9),
            "event_time": "19:30",
            "venue_name": "Apex International Stadium",
            "city": "Mumbai",
            "tier_id": "CLUB",
            "tier_name": "Club Lower Bowl",
            "quantity": 2,
            "unit_price": 85.0,
            "subtotal": 170.0,
            "convenience_fee": 8.5,
            "total_amount": 178.5,
            "status": "CONFIRMED",
            "ticket_code": "SSP-01-A94F2C",
            "seat_numbers": ["CLUB-E19", "CLUB-E20"],
            "refund_amount": 0.0,
            "refund_pct": 0,
            "checked_in_at": None,
            "cancelled_at": None,
            "created_at": now,
        },
        {
            "booking_id": "bk-demo-1002",
            "user_id": "usr-fan-01",
            "user_name": "Arjun Deshmukh",
            "user_email": "fan@sportsphere.cloud",
            "event_id": "evt-cricket-01",
            "event_title": "Super T20 Derby: Bengaluru Blazers vs Chennai Kings",
            "event_date": future_date_str(14),
            "event_time": "19:00",
            "venue_name": "Horizon Cricket Oval",
            "city": "Bengaluru",
            "tier_id": "EAST",
            "tier_name": "East Terrace Boundary",
            "quantity": 1,
            "unit_price": 68.0,
            "subtotal": 68.0,
            "convenience_fee": 3.4,
            "total_amount": 71.4,
            "status": "CONFIRMED",
            "ticket_code": "SSP-01-C71B8E",
            "seat_numbers": ["EAST-F08"],
            "refund_amount": 0.0,
            "refund_pct": 0,
            "checked_in_at": None,
            "cancelled_at": None,
            "created_at": now,
        },
        {
            "booking_id": "bk-demo-1003",
            "user_id": "usr-org-01",
            "user_name": "Meera Nair",
            "user_email": "organizer@sportsphere.cloud",
            "event_id": "evt-basketball-01",
            "event_title": "Hoops Nations Semi-Final Doubleheader",
            "event_date": future_date_str(6),
            "event_time": "18:00",
            "venue_name": "Vertex Indoor Arena",
            "city": "Hyderabad",
            "tier_id": "COURT",
            "tier_name": "Courtside Baseline",
            "quantity": 2,
            "unit_price": 140.0,
            "subtotal": 280.0,
            "convenience_fee": 14.0,
            "total_amount": 294.0,
            "status": "CHECKED_IN",
            "ticket_code": "SSP-01-B22D91",
            "seat_numbers": ["COUR-B05", "COUR-B06"],
            "refund_amount": 0.0,
            "refund_pct": 0,
            "checked_in_at": now,
            "cancelled_at": None,
            "created_at": now,
        },
    ]

    teams = [
        {
            "team_id": "tm-01",
            "event_id": "evt-football-01",
            "event_title": "Champions Cup Final: Mumbai Strikers vs Delhi United",
            "team_name": "Mumbai Strikers FC",
            "sport": "Football",
            "captain_name": "Kabir Verma",
            "captain_email": "kabir@mumbaistrikers.in",
            "contact_phone": "+91-9820011223",
            "roster_size": 22,
            "division": "Premier Pro",
            "status": "APPROVED",
            "registered_by": "usr-org-01",
            "notes": "Home finalist — confirmed blue kit.",
            "created_at": now,
        },
        {
            "team_id": "tm-02",
            "event_id": "evt-football-01",
            "event_title": "Champions Cup Final: Mumbai Strikers vs Delhi United",
            "team_name": "Delhi United SC",
            "sport": "Football",
            "captain_name": "Raghav Gill",
            "captain_email": "raghav@delhiunited.in",
            "contact_phone": "+91-9811033445",
            "roster_size": 22,
            "division": "Premier Pro",
            "status": "APPROVED",
            "registered_by": "usr-org-01",
            "notes": "Away finalist — arriving 48h prior.",
            "created_at": now,
        },
        {
            "team_id": "tm-03",
            "event_id": "evt-cricket-01",
            "event_title": "Super T20 Derby: Bengaluru Blazers vs Chennai Kings",
            "team_name": "Western Chargers XI",
            "sport": "Cricket",
            "captain_name": "Siddharth Rao",
            "captain_email": "sid@westernchargers.in",
            "contact_phone": "+91-9845099881",
            "roster_size": 16,
            "division": "Challenger Open",
            "status": "PENDING",
            "registered_by": "usr-fan-01",
            "notes": "Exhibition warm-up squad registration awaiting organizer review.",
            "created_at": now,
        },
        {
            "team_id": "tm-04",
            "event_id": "evt-athletics-01",
            "event_title": "National Track & Field Twilight Invitational",
            "team_name": "Coastal Sprinters Club",
            "sport": "Athletics",
            "captain_name": "Ananya Iyer",
            "captain_email": "ananya@coastalsprinters.in",
            "contact_phone": "+91-9444012345",
            "roster_size": 8,
            "division": "4x400m Relay",
            "status": "APPROVED",
            "registered_by": "usr-org-01",
            "notes": "Verified qualifying times submitted.",
            "created_at": now,
        },
    ]

    notifications = [
        {
            "notification_id": "ntf-seed-01",
            "timestamp": now,
            "event_type": "BOOKING_CONFIRMED",
            "subject": "SportSphere Ticket Confirmed: Champions Cup Final",
            "message": "Your 2 ticket(s) for Champions Cup Final: Mumbai Strikers vs Delhi United are confirmed. Code: SSP-01-A94F2C. Seats: CLUB-E19, CLUB-E20.",
            "recipient": "fan@sportsphere.cloud",
            "event_id": "evt-football-01",
            "channel": "SNS",
            "mode": "LOCAL_SIMULATED",
            "status": "DELIVERED",
            "message_id": "sim-msg-0001",
        },
        {
            "notification_id": "ntf-seed-02",
            "timestamp": now,
            "event_type": "LOW_INVENTORY_ALERT",
            "subject": "Low Inventory Alert: VIP Skybox Lounge",
            "message": "Champions Cup Final VIP Skybox Lounge has only 4 seats remaining (83.6% overall event occupancy).",
            "recipient": "organizers-topic",
            "event_id": "evt-football-01",
            "channel": "SNS",
            "mode": "LOCAL_SIMULATED",
            "status": "DELIVERED",
            "message_id": "sim-msg-0002",
        },
        {
            "notification_id": "ntf-seed-03",
            "timestamp": now,
            "event_type": "EVENT_BROADCAST",
            "subject": "Gates Opening Early for Hoops Nations Playoffs",
            "message": "Vertex Indoor Arena doors open at 16:30 for pre-game dunk contest and QR express check-in.",
            "recipient": "all-event-subscribers",
            "event_id": "evt-basketball-01",
            "channel": "SNS",
            "mode": "LOCAL_SIMULATED",
            "status": "DELIVERED",
            "message_id": "sim-msg-0003",
        },
    ]

    return {
        "meta": {
            "app": "SportSphere",
            "version": "1.0.0",
            "seeded_at": now,
        },
        "users": users,
        "venues": venues,
        "events": events,
        "bookings": bookings,
        "teams": teams,
        "notifications": notifications,
    }


# =============================================================================
# Unified Data Store (AWS DynamoDB + Local JSON Demo Mode)
# =============================================================================


class SportSphereDataStore:
    """
    Abstraction over Amazon DynamoDB/SNS (AWS mode) and persistent JSON storage
    in instance/demo_data.json (Local Demo Mode).
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode = "LOCAL_DEMO"
        self.aws_error: Optional[str] = None
        self.dynamodb = None
        self.sns = None
        self.tables: Dict[str, Any] = {}
        self.local_data: Dict[str, Any] = {}
        self._initialize()

    def _initialize(self) -> None:
        should_try_aws = REQUESTED_MODE == "aws" or (
            REQUESTED_MODE == "auto"
            and os.getenv("SPORTSPHERE_USE_AWS", "").lower() in {"1", "true", "yes"}
        )

        if should_try_aws and BOTO3_AVAILABLE:
            try:
                session_aws = boto3.Session(region_name=AWS_REGION)
                self.dynamodb = session_aws.resource("dynamodb")
                self.sns = session_aws.client("sns")
                # Lightweight connectivity check via describe_table on users table
                for key_name, tbl_name in TABLE_NAMES.items():
                    table = self.dynamodb.Table(tbl_name)
                    table.load()
                    self.tables[key_name] = table
                self.mode = "AWS"
                logger.info(
                    "Connected to AWS DynamoDB & SNS in region %s using default credential chain.",
                    AWS_REGION,
                )
                return
            except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
                self.aws_error = str(exc)
                if REQUESTED_MODE == "aws":
                    logger.error(
                        "SPORTSPHERE_MODE=aws requested, but AWS initialization failed: %s",
                        exc,
                    )
                else:
                    logger.warning(
                        "AWS resources unavailable (%s). Falling back to Local Demo Mode.",
                        exc,
                    )
        elif REQUESTED_MODE == "aws" and not BOTO3_AVAILABLE:
            self.aws_error = "boto3 package is not installed."

        # Initialize Local Demo Mode with persistent JSON file
        self.mode = "LOCAL_DEMO"
        self._load_or_seed_local()
        logger.info("Running in LOCAL_DEMO mode using %s", LOCAL_DB_PATH)

    def _load_or_seed_local(self) -> None:
        with self._lock:
            if LOCAL_DB_PATH.exists():
                try:
                    with LOCAL_DB_PATH.open("r", encoding="utf-8") as fh:
                        loaded = json.load(fh)
                    for col in ("users", "venues", "events", "bookings", "teams", "notifications"):
                        loaded.setdefault(col, [])
                    self.local_data = loaded
                    return
                except (json.JSONDecodeError, OSError) as exc:
                    logger.warning("Corrupt local demo file (%s); re-seeding.", exc)
            self.local_data = build_seed_data()
            self._save_local()

    def _save_local(self) -> None:
        """Atomically persist local JSON data so records survive restarts."""
        with self._lock:
            INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
            tmp_path = LOCAL_DB_PATH.with_suffix(".tmp")
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(self.local_data, fh, indent=2, ensure_ascii=False)
            os.replace(tmp_path, LOCAL_DB_PATH)

    def reset_demo_data(self) -> Dict[str, Any]:
        """Reset Local Demo Mode back to realistic seed records."""
        if self.mode == "AWS":
            raise RuntimeError("Demo data reset is only allowed in LOCAL_DEMO mode.")
        with self._lock:
            self.local_data = build_seed_data()
            self._save_local()
            return self.get_counts()

    # ----- Low-level collection helpers -----

    def _scan_table(self, name: str) -> List[Dict[str, Any]]:
        if self.mode == "AWS":
            table = self.tables[name]
            items: List[Dict[str, Any]] = []
            resp = table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            return [from_dynamodb(i) for i in items]
        with self._lock:
            return copy.deepcopy(self.local_data.get(name, []))

    def get_counts(self) -> Dict[str, int]:
        return {
            col: len(self._scan_table(col))
            for col in ("users", "venues", "events", "bookings", "teams", "notifications")
        }

    # ----- Users -----

    def list_users(self) -> List[Dict[str, Any]]:
        return self._scan_table("users")

    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        if self.mode == "AWS":
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return from_dynamodb(item) if item else None
        with self._lock:
            for u in self.local_data["users"]:
                if u["user_id"] == user_id:
                    return copy.deepcopy(u)
            return None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = email.strip().lower()
        for u in self.list_users():
            if str(u.get("email", "")).strip().lower() == target:
                return u
        return None

    def create_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "AWS":
            self.tables["users"].put_item(Item=to_dynamodb(user))
            return user
        with self._lock:
            self.local_data["users"].append(copy.deepcopy(user))
            self._save_local()
            return copy.deepcopy(user)

    # ----- Venues -----

    def list_venues(self) -> List[Dict[str, Any]]:
        venues = self._scan_table("venues")
        return sorted(venues, key=lambda v: v.get("name", ""))

    def get_venue(self, venue_id: str) -> Optional[Dict[str, Any]]:
        if self.mode == "AWS":
            resp = self.tables["venues"].get_item(Key={"venue_id": venue_id})
            item = resp.get("Item")
            return from_dynamodb(item) if item else None
        with self._lock:
            for v in self.local_data["venues"]:
                if v["venue_id"] == venue_id:
                    return copy.deepcopy(v)
            return None

    def save_venue(self, venue: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "AWS":
            self.tables["venues"].put_item(Item=to_dynamodb(venue))
            return venue
        with self._lock:
            venues = self.local_data["venues"]
            for idx, existing in enumerate(venues):
                if existing["venue_id"] == venue["venue_id"]:
                    venues[idx] = copy.deepcopy(venue)
                    self._save_local()
                    return copy.deepcopy(venue)
            venues.append(copy.deepcopy(venue))
            self._save_local()
            return copy.deepcopy(venue)

    def delete_venue(self, venue_id: str) -> bool:
        if self.mode == "AWS":
            self.tables["venues"].delete_item(Key={"venue_id": venue_id})
            return True
        with self._lock:
            before = len(self.local_data["venues"])
            self.local_data["venues"] = [
                v for v in self.local_data["venues"] if v["venue_id"] != venue_id
            ]
            if len(self.local_data["venues"]) != before:
                self._save_local()
                return True
            return False

    # ----- Events -----

    def list_events(self) -> List[Dict[str, Any]]:
        events = [compute_event_totals_and_status(e) for e in self._scan_table("events")]
        return sorted(events, key=lambda e: (e.get("event_date", ""), e.get("event_time", "")))

    def get_event(self, event_id: str) -> Optional[Dict[str, Any]]:
        if self.mode == "AWS":
            resp = self.tables["events"].get_item(Key={"event_id": event_id})
            item = resp.get("Item")
            return compute_event_totals_and_status(from_dynamodb(item)) if item else None
        with self._lock:
            for e in self.local_data["events"]:
                if e["event_id"] == event_id:
                    return compute_event_totals_and_status(copy.deepcopy(e))
            return None

    def save_event(self, event: Dict[str, Any]) -> Dict[str, Any]:
        compute_event_totals_and_status(event)
        if self.mode == "AWS":
            self.tables["events"].put_item(Item=to_dynamodb(event))
            return event
        with self._lock:
            events = self.local_data["events"]
            for idx, existing in enumerate(events):
                if existing["event_id"] == event["event_id"]:
                    events[idx] = copy.deepcopy(event)
                    self._save_local()
                    return copy.deepcopy(event)
            events.append(copy.deepcopy(event))
            self._save_local()
            return copy.deepcopy(event)

    def delete_event(self, event_id: str) -> bool:
        if self.mode == "AWS":
            self.tables["events"].delete_item(Key={"event_id": event_id})
            return True
        with self._lock:
            before = len(self.local_data["events"])
            self.local_data["events"] = [
                e for e in self.local_data["events"] if e["event_id"] != event_id
            ]
            if len(self.local_data["events"]) != before:
                self._save_local()
                return True
            return False

    # ----- Bookings -----

    def list_bookings(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        items = self._scan_table("bookings")
        if user_id:
            items = [b for b in items if b.get("user_id") == user_id]
        return sorted(items, key=lambda b: b.get("created_at", ""), reverse=True)

    def get_booking(self, booking_id: str) -> Optional[Dict[str, Any]]:
        for b in self._scan_table("bookings"):
            if b.get("booking_id") == booking_id:
                return b
        return None

    def get_booking_by_code(self, ticket_code: str) -> Optional[Dict[str, Any]]:
        target = ticket_code.strip().upper()
        for b in self._scan_table("bookings"):
            if str(b.get("ticket_code", "")).strip().upper() == target:
                return b
        return None

    def save_booking(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "AWS":
            self.tables["bookings"].put_item(Item=to_dynamodb(booking))
            return booking
        with self._lock:
            bookings = self.local_data["bookings"]
            for idx, existing in enumerate(bookings):
                if existing["booking_id"] == booking["booking_id"]:
                    bookings[idx] = copy.deepcopy(booking)
                    self._save_local()
                    return copy.deepcopy(booking)
            bookings.append(copy.deepcopy(booking))
            self._save_local()
            return copy.deepcopy(booking)

    # ----- Teams -----

    def list_teams(self, event_id: Optional[str] = None) -> List[Dict[str, Any]]:
        teams = self._scan_table("teams")
        if event_id:
            teams = [t for t in teams if t.get("event_id") == event_id]
        return sorted(teams, key=lambda t: t.get("created_at", ""), reverse=True)

    def get_team(self, team_id: str) -> Optional[Dict[str, Any]]:
        for t in self._scan_table("teams"):
            if t.get("team_id") == team_id:
                return t
        return None

    def save_team(self, team: Dict[str, Any]) -> Dict[str, Any]:
        if self.mode == "AWS":
            self.tables["teams"].put_item(Item=to_dynamodb(team))
            return team
        with self._lock:
            teams = self.local_data["teams"]
            for idx, existing in enumerate(teams):
                if existing["team_id"] == team["team_id"]:
                    teams[idx] = copy.deepcopy(team)
                    self._save_local()
                    return copy.deepcopy(team)
            teams.append(copy.deepcopy(team))
            self._save_local()
            return copy.deepcopy(team)

    def delete_team(self, team_id: str, event_id: Optional[str] = None) -> bool:
        if self.mode == "AWS":
            if not event_id:
                found = self.get_team(team_id)
                if not found:
                    return False
                event_id = found["event_id"]
            self.tables["teams"].delete_item(
                Key={"event_id": event_id, "team_id": team_id}
            )
            return True
        with self._lock:
            before = len(self.local_data["teams"])
            self.local_data["teams"] = [
                t for t in self.local_data["teams"] if t["team_id"] != team_id
            ]
            if len(self.local_data["teams"]) != before:
                self._save_local()
                return True
            return False

    # ----- Notifications (Amazon SNS + Local Simulation) -----

    def list_notifications(self, limit: int = 100) -> List[Dict[str, Any]]:
        notes = self._scan_table("notifications")
        notes.sort(key=lambda n: n.get("timestamp", ""), reverse=True)
        return notes[:limit]

    def publish_notification(
        self,
        event_type: str,
        subject: str,
        message: str,
        recipient: str = "sportsphere-subscribers",
        event_id: str = "GLOBAL",
    ) -> Dict[str, Any]:
        """
        Publish a notification to Amazon SNS when in AWS mode with a configured
        Topic ARN, or simulate and persist the notification locally otherwise.
        """
        now = utc_now_iso()
        notification_id = f"ntf-{uuid.uuid4().hex[:10]}"
        sns_mode = "LOCAL_SIMULATED"
        status = "DELIVERED"
        message_id = f"sim-{uuid.uuid4().hex[:8]}"

        if self.mode == "AWS" and self.sns and SNS_TOPIC_ARN:
            try:
                resp = self.sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "event_id": {"DataType": "String", "StringValue": event_id},
                    },
                )
                sns_mode = "AWS_SNS"
                message_id = resp.get("MessageId", message_id)
                logger.info("SNS published (%s) MessageId=%s", event_type, message_id)
            except (ClientError, BotoCoreError, Exception) as exc:
                sns_mode = "AWS_SNS_FALLBACK"
                status = f"FAILED: {str(exc)[:120]}"
                logger.error("SNS publish failed for %s: %s", event_type, exc)
        else:
            logger.info("[SIMULATED SNS | %s] %s -> %s: %s", event_type, recipient, subject, message)

        record = {
            "notification_id": notification_id,
            "timestamp": now,
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "recipient": recipient,
            "event_id": event_id,
            "channel": "SNS",
            "mode": sns_mode,
            "status": status,
            "message_id": message_id,
        }

        if self.mode == "AWS":
            try:
                self.tables["notifications"].put_item(Item=to_dynamodb(record))
            except Exception as exc:
                logger.warning("Failed to log notification in DynamoDB: %s", exc)
        else:
            with self._lock:
                self.local_data["notifications"].append(copy.deepcopy(record))
                self._save_local()

        return record


# =============================================================================
# Flask App Initialization & Auth Decorators
# =============================================================================

app = Flask(__name__, instance_path=str(INSTANCE_DIR))
app.secret_key = os.getenv("SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    JSON_SORT_KEYS=False,
)

store = SportSphereDataStore()


def get_current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    user = store.get_user_by_id(uid)
    if not user:
        session.clear()
        return None
    return user


def api_login_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            return jsonify({"error": "Authentication required. Please sign in."}), 401
        return fn(*args, **kwargs)

    return wrapper


def api_role_required(*roles: str):
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                return jsonify({"error": "Authentication required."}), 401
            if user.get("role") not in roles:
                return jsonify({"error": "Insufficient permissions for this action."}), 403
            return fn(*args, **kwargs)

        return wrapper

    return decorator


@app.context_processor
def inject_globals():
    user = sanitize_user(get_current_user())
    ticket_count = 0
    if user:
        ticket_count = sum(
            1
            for b in store.list_bookings(user["user_id"])
            if b.get("status") in {"CONFIRMED", "CHECKED_IN"}
        )
    return {
        "current_user": user,
        "app_mode": store.mode,
        "aws_region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
        "valid_sports": VALID_SPORTS,
        "ticket_count": ticket_count,
    }


@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "API endpoint or resource not found."}), 404
    return render_template("index.html", error_banner="The page you requested was not found."), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "An unexpected server error occurred."}), 500
    return render_template("index.html", error_banner="An unexpected error occurred. Please try again."), 500


# =============================================================================
# Frontend Page Routes
# =============================================================================


@app.route("/")
def index():
    events = store.list_events()
    venues = store.list_venues()
    teams = store.list_teams()
    bookings = store.list_bookings()
    stats = {
        "total_events": len(events),
        "total_venues": len(venues),
        "available_seats": sum(e.get("available_seats", 0) for e in events if e.get("status") != "CANCELLED"),
        "active_bookings": sum(1 for b in bookings if b.get("status") in {"CONFIRMED", "CHECKED_IN"}),
        "registered_teams": len(teams),
    }
    return render_template("index.html", stats=stats, featured_events=events[:3], all_events=events)


@app.route("/events")
def events_page():
    return render_template("events.html", venues=store.list_venues())


@app.route("/events/<event_id>")
def event_detail_page(event_id: str):
    event = store.get_event(event_id)
    if not event:
        return render_template("events.html", venues=store.list_venues(), error_banner="Event not found."), 404
    venue = store.get_venue(event.get("venue_id", ""))
    event_teams = store.list_teams(event_id=event_id)
    return render_template("event_detail.html", event=event, venue=venue, event_teams=event_teams)


@app.route("/my-tickets")
def my_tickets_page():
    user = get_current_user()
    if not user:
        return redirect(url_for("login_page", next="/my-tickets"))
    return render_template("my_tickets.html")


@app.route("/teams")
def teams_page():
    events = [e for e in store.list_events() if e.get("status") not in {"CANCELLED", "COMPLETED"}]
    return render_template("teams.html", events=events)


@app.route("/venues")
def venues_page():
    return render_template("venues.html")


@app.route("/organizer")
def organizer_page():
    user = get_current_user()
    if not user:
        return redirect(url_for("login_page", next="/organizer"))
    if user.get("role") not in {"organizer", "admin"}:
        return redirect(url_for("index"))
    return render_template("organizer.html", venues=store.list_venues(), table_names=TABLE_NAMES)


@app.route("/login")
def login_page():
    if get_current_user():
        return redirect(url_for("index"))
    return render_template("login.html", next_url=request.args.get("next", "/"))


@app.route("/register")
def register_page():
    if get_current_user():
        return redirect(url_for("index"))
    return render_template("register.html")


@app.route("/logout")
def logout_redirect():
    session.clear()
    return redirect(url_for("index"))


# =============================================================================
# REST API: Health & System Info
# =============================================================================


@app.route("/api/health", methods=["GET"])
def api_health():
    try:
        counts = store.get_counts()
        return jsonify(
            {
                "status": "healthy",
                "mode": store.mode,
                "requested_mode": REQUESTED_MODE,
                "aws_region": AWS_REGION,
                "boto3_available": BOTO3_AVAILABLE,
                "sns_topic_configured": bool(SNS_TOPIC_ARN),
                "sns_topic_arn_masked": (
                    SNS_TOPIC_ARN[:24] + "..." + SNS_TOPIC_ARN[-10:]
                    if len(SNS_TOPIC_ARN) > 36
                    else (SNS_TOPIC_ARN or "Not configured (Local simulation active)")
                ),
                "tables": TABLE_NAMES,
                "local_storage_path": str(LOCAL_DB_PATH) if store.mode == "LOCAL_DEMO" else None,
                "aws_notice": store.aws_error,
                "counts": counts,
                "timestamp": utc_now_iso(),
            }
        )
    except Exception as exc:
        logger.exception("Health check failed")
        return jsonify({"status": "degraded", "error": str(exc)}), 503


# =============================================================================
# REST API: Authentication
# =============================================================================


@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    user = get_current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": sanitize_user(user)})


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    data = request.get_json(silent=True) or {}
    full_name = str(data.get("full_name", "")).strip()
    email = str(data.get("email", "")).strip().lower()
    phone = str(data.get("phone", "")).strip()
    password = str(data.get("password", ""))
    favorite_sport = str(data.get("favorite_sport", "Football")).strip()
    role = str(data.get("role", "fan")).strip().lower()

    if len(full_name) < 2:
        return jsonify({"error": "Full name must be at least 2 characters."}), 400
    if not EMAIL_RE.match(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if role not in {"fan", "organizer"}:
        role = "fan"
    if favorite_sport not in VALID_SPORTS:
        favorite_sport = "Football"

    if store.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": f"usr-{uuid.uuid4().hex[:8]}",
        "full_name": full_name,
        "email": email,
        "phone": phone or "Not provided",
        "role": role,
        "favorite_sport": favorite_sport,
        "password_hash": generate_password_hash(password),
        "created_at": utc_now_iso(),
    }
    store.create_user(user)
    session["user_id"] = user["user_id"]

    store.publish_notification(
        event_type="USER_REGISTERED",
        subject=f"Welcome to SportSphere, {full_name}!",
        message=f"Your {role.title()} account ({email}) is ready. Explore live matches, book e-tickets, and receive real-time alerts.",
        recipient=email,
        event_id="GLOBAL",
    )

    return jsonify({"message": "Account created successfully.", "user": sanitize_user(user)}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    data = request.get_json(silent=True) or {}
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", ""))

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    return jsonify({"message": "Signed in successfully.", "user": sanitize_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


# =============================================================================
# REST API: Events CRUD
# =============================================================================


@app.route("/api/events", methods=["GET"])
def api_list_events():
    events = store.list_events()
    sport = request.args.get("sport", "").strip()
    city = request.args.get("city", "").strip().lower()
    status = request.args.get("status", "").strip().upper()
    query = request.args.get("q", "").strip().lower()
    sort_by = request.args.get("sort", "date").strip().lower()

    if sport and sport.lower() != "all":
        events = [e for e in events if str(e.get("sport", "")).lower() == sport.lower()]
    if city and city != "all":
        events = [e for e in events if str(e.get("city", "")).lower() == city]
    if status and status != "ALL":
        events = [e for e in events if str(e.get("status", "")).upper() == status]
    if query:
        events = [
            e
            for e in events
            if query in str(e.get("title", "")).lower()
            or query in str(e.get("venue_name", "")).lower()
            or query in str(e.get("city", "")).lower()
            or query in str(e.get("sport", "")).lower()
            or query in str(e.get("teams_summary", "")).lower()
        ]

    if sort_by == "price_asc":
        events.sort(key=lambda e: e.get("min_price", 0))
    elif sort_by == "price_desc":
        events.sort(key=lambda e: e.get("min_price", 0), reverse=True)
    elif sort_by == "popular":
        events.sort(key=lambda e: e.get("occupancy_pct", 0), reverse=True)
    else:
        events.sort(key=lambda e: (e.get("event_date", ""), e.get("event_time", "")))

    return jsonify({"events": events, "count": len(events)})


@app.route("/api/events/<event_id>", methods=["GET"])
def api_get_event(event_id: str):
    event = store.get_event(event_id)
    if not event:
        return jsonify({"error": "Event not found."}), 404
    venue = store.get_venue(event.get("venue_id", ""))
    teams = store.list_teams(event_id=event_id)
    return jsonify({"event": event, "venue": venue, "teams": teams})


def _validate_and_normalize_tiers(raw_tiers: Any, existing_tiers: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    if not isinstance(raw_tiers, list) or not raw_tiers:
        raise ValueError("At least one ticket tier is required.")

    existing_sold_map = {t["tier_id"]: parse_int(t.get("sold", 0)) for t in (existing_tiers or [])}
    normalized: List[Dict[str, Any]] = []
    seen_ids = set()

    for idx, tier in enumerate(raw_tiers):
        name = str(tier.get("name", "")).strip()
        if not name:
            raise ValueError(f"Tier #{idx + 1} must have a name.")
        raw_id = str(tier.get("tier_id", "")).strip().upper()
        if not raw_id:
            raw_id = re.sub(r"[^A-Z0-9]", "", name.upper())[:6] or f"T{idx + 1}"
        if raw_id in seen_ids:
            raw_id = f"{raw_id}{idx + 1}"
        seen_ids.add(raw_id)

        price = parse_float(tier.get("price", -1), -1)
        capacity = parse_int(tier.get("capacity", -1), -1)
        sold = existing_sold_map.get(raw_id, max(0, parse_int(tier.get("sold", 0))))
        if price < 0:
            raise ValueError(f"Tier '{name}' price cannot be negative.")
        if capacity <= 0:
            raise ValueError(f"Tier '{name}' capacity must be greater than zero.")
        if capacity < sold:
            raise ValueError(f"Tier '{name}' capacity cannot be less than {sold} already sold seats.")

        normalized.append(
            {
                "tier_id": raw_id,
                "name": name,
                "price": round(price, 2),
                "capacity": capacity,
                "sold": sold,
                "perks": str(tier.get("perks", "Standard stadium entry")).strip(),
            }
        )
    return normalized


@app.route("/api/events", methods=["POST"])
@api_role_required("organizer", "admin")
def api_create_event():
    user = get_current_user()
    data = request.get_json(silent=True) or {}

    title = str(data.get("title", "")).strip()
    sport = str(data.get("sport", "")).strip()
    category = str(data.get("category", "Championship")).strip()
    venue_id = str(data.get("venue_id", "")).strip()
    event_date = str(data.get("event_date", "")).strip()
    event_time = str(data.get("event_time", "19:00")).strip()
    teams_summary = str(data.get("teams_summary", "Participating Squads TBA")).strip()
    description = str(data.get("description", "")).strip()
    featured = bool(data.get("featured", False))
    registration_open = bool(data.get("registration_open", True))
    max_teams = max(2, parse_int(data.get("max_teams", 12), 12))

    if len(title) < 4:
        return jsonify({"error": "Event title must be at least 4 characters."}), 400
    if sport not in VALID_SPORTS:
        return jsonify({"error": f"Sport must be one of: {', '.join(VALID_SPORTS)}."}), 400
    if not DATE_RE.match(event_date):
        return jsonify({"error": "Event date must use YYYY-MM-DD format."}), 400
    if not TIME_RE.match(event_time):
        return jsonify({"error": "Event time must use HH:MM format."}), 400

    venue = store.get_venue(venue_id)
    if not venue:
        return jsonify({"error": "Selected venue does not exist."}), 400

    try:
        tiers = _validate_and_normalize_tiers(data.get("tiers", []))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    now = utc_now_iso()
    event_id = f"evt-{sport.lower()[:4]}-{uuid.uuid4().hex[:6]}"
    event = {
        "event_id": event_id,
        "title": title,
        "sport": sport,
        "category": category or "Championship",
        "venue_id": venue_id,
        "venue_name": venue["name"],
        "city": venue["city"],
        "event_date": event_date,
        "event_time": event_time,
        "status": "UPCOMING",
        "featured": featured,
        "teams_summary": teams_summary,
        "description": description or f"Live {sport} action at {venue['name']}, {venue['city']}.",
        "organizer_id": user["user_id"],
        "image_url": SPORT_IMAGE_MAP.get(sport, SPORT_IMAGE_MAP["Football"]),
        "registration_open": registration_open,
        "max_teams": max_teams,
        "tiers": tiers,
        "created_at": now,
        "updated_at": now,
    }

    saved = store.save_event(event)
    store.publish_notification(
        event_type="EVENT_CREATED",
        subject=f"New Event Live: {title}",
        message=f"Tickets are now open for {title} ({sport}) at {venue['name']}, {venue['city']} on {event_date} at {event_time}.",
        recipient="all-event-subscribers",
        event_id=event_id,
    )
    return jsonify({"message": "Event created and published.", "event": saved}), 201


@app.route("/api/events/<event_id>", methods=["PUT"])
@api_role_required("organizer", "admin")
def api_update_event(event_id: str):
    event = store.get_event(event_id)
    if not event:
        return jsonify({"error": "Event not found."}), 404

    data = request.get_json(silent=True) or {}
    if "title" in data:
        title = str(data["title"]).strip()
        if len(title) < 4:
            return jsonify({"error": "Event title must be at least 4 characters."}), 400
        event["title"] = title
    if "sport" in data and str(data["sport"]).strip() in VALID_SPORTS:
        event["sport"] = str(data["sport"]).strip()
        event["image_url"] = SPORT_IMAGE_MAP[event["sport"]]
    if "category" in data:
        event["category"] = str(data["category"]).strip() or event["category"]
    if "venue_id" in data:
        venue = store.get_venue(str(data["venue_id"]).strip())
        if not venue:
            return jsonify({"error": "Selected venue does not exist."}), 400
        event["venue_id"] = venue["venue_id"]
        event["venue_name"] = venue["name"]
        event["city"] = venue["city"]
    if "event_date" in data:
        if not DATE_RE.match(str(data["event_date"]).strip()):
            return jsonify({"error": "Event date must use YYYY-MM-DD format."}), 400
        event["event_date"] = str(data["event_date"]).strip()
    if "event_time" in data:
        if not TIME_RE.match(str(data["event_time"]).strip()):
            return jsonify({"error": "Event time must use HH:MM format."}), 400
        event["event_time"] = str(data["event_time"]).strip()
    if "teams_summary" in data:
        event["teams_summary"] = str(data["teams_summary"]).strip()
    if "description" in data:
        event["description"] = str(data["description"]).strip()
    if "featured" in data:
        event["featured"] = bool(data["featured"])
    if "registration_open" in data:
        event["registration_open"] = bool(data["registration_open"])
    if "max_teams" in data:
        event["max_teams"] = max(2, parse_int(data["max_teams"], event.get("max_teams", 12)))
    if "status" in data:
        new_status = str(data["status"]).strip().upper()
        if new_status in VALID_EVENT_STATUSES:
            event["status"] = new_status
    if "tiers" in data:
        try:
            event["tiers"] = _validate_and_normalize_tiers(data["tiers"], event.get("tiers", []))
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

    event["updated_at"] = utc_now_iso()
    saved = store.save_event(event)

    ev_type = "EVENT_CANCELLED" if saved.get("status") == "CANCELLED" else "EVENT_UPDATED"
    store.publish_notification(
        event_type=ev_type,
        subject=f"Event Update: {saved['title']}",
        message=f"Status: {saved['status']}. Scheduled for {saved['event_date']} {saved['event_time']} at {saved['venue_name']}, {saved['city']}.",
        recipient=f"event-{event_id}-subscribers",
        event_id=event_id,
    )
    return jsonify({"message": "Event updated successfully.", "event": saved})


@app.route("/api/events/<event_id>", methods=["DELETE"])
@api_role_required("organizer", "admin")
def api_delete_event(event_id: str):
    event = store.get_event(event_id)
    if not event:
        return jsonify({"error": "Event not found."}), 404
    store.delete_event(event_id)
    store.publish_notification(
        event_type="EVENT_CANCELLED",
        subject=f"Event Removed: {event['title']}",
        message=f"The event '{event['title']}' originally set for {event['event_date']} has been removed by the organizer.",
        recipient="all-event-subscribers",
        event_id=event_id,
    )
    return jsonify({"message": "Event deleted successfully."})


# =============================================================================
# REST API: Ticket Bookings, Cancellation & Gate Check-In
# =============================================================================


@app.route("/api/bookings", methods=["GET"])
@api_login_required
def api_list_bookings():
    user = get_current_user()
    scope = request.args.get("scope", "mine").strip().lower()
    if scope == "all" and user.get("role") in {"organizer", "admin"}:
        bookings = store.list_bookings()
    else:
        bookings = store.list_bookings(user_id=user["user_id"])
    return jsonify({"bookings": bookings, "count": len(bookings)})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@api_login_required
def api_get_booking(booking_id: str):
    user = get_current_user()
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking.get("user_id") != user["user_id"] and user.get("role") not in {"organizer", "admin"}:
        return jsonify({"error": "Access denied."}), 403
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
@api_login_required
def api_create_booking():
    user = get_current_user()
    data = request.get_json(silent=True) or {}
    event_id = str(data.get("event_id", "")).strip()
    tier_id = str(data.get("tier_id", "")).strip().upper()
    quantity = parse_int(data.get("quantity", 0))
    notify_phone = str(data.get("notify_phone", user.get("phone", ""))).strip()

    if not event_id or not tier_id:
        return jsonify({"error": "Event and ticket tier are required."}), 400
    if quantity < 1 or quantity > MAX_TICKETS_PER_BOOKING:
        return jsonify({"error": f"Ticket quantity must be between 1 and {MAX_TICKETS_PER_BOOKING}."}), 400

    with store._lock:
        event = store.get_event(event_id)
        if not event:
            return jsonify({"error": "Selected event was not found."}), 404
        if event.get("status") in {"CANCELLED", "COMPLETED"}:
            return jsonify({"error": f"Booking is closed because this event is {event['status']}."}), 400

        target_tier = None
        for t in event.get("tiers", []):
            if str(t.get("tier_id", "")).upper() == tier_id:
                target_tier = t
                break
        if not target_tier:
            return jsonify({"error": "Selected ticket tier does not exist."}), 404

        available = parse_int(target_tier["capacity"]) - parse_int(target_tier["sold"])
        if available < quantity:
            return (
                jsonify(
                    {
                        "error": f"Only {available} seat(s) left in {target_tier['name']}. Please reduce quantity."
                    }
                ),
                409,
            )

        start_sold = parse_int(target_tier["sold"])
        target_tier["sold"] = start_sold + quantity
        seat_numbers = allocate_seat_numbers(tier_id, start_sold, quantity)
        event["updated_at"] = utc_now_iso()
        updated_event = store.save_event(event)

        unit_price = round(parse_float(target_tier["price"]), 2)
        subtotal = round(unit_price * quantity, 2)
        convenience_fee = round(subtotal * CONVENIENCE_FEE_RATE, 2)
        total_amount = round(subtotal + convenience_fee, 2)

        booking = {
            "booking_id": f"bk-{uuid.uuid4().hex[:8]}",
            "user_id": user["user_id"],
            "user_name": user["full_name"],
            "user_email": user["email"],
            "notify_phone": notify_phone,
            "event_id": event["event_id"],
            "event_title": event["title"],
            "event_date": event["event_date"],
            "event_time": event["event_time"],
            "venue_name": event["venue_name"],
            "city": event["city"],
            "tier_id": target_tier["tier_id"],
            "tier_name": target_tier["name"],
            "quantity": quantity,
            "unit_price": unit_price,
            "subtotal": subtotal,
            "convenience_fee": convenience_fee,
            "total_amount": total_amount,
            "status": "CONFIRMED",
            "ticket_code": generate_ticket_code(event["event_id"]),
            "seat_numbers": seat_numbers,
            "refund_amount": 0.0,
            "refund_pct": 0,
            "checked_in_at": None,
            "cancelled_at": None,
            "created_at": utc_now_iso(),
        }
        store.save_booking(booking)

    # Send SNS booking confirmation
    notification = store.publish_notification(
        event_type="BOOKING_CONFIRMED",
        subject=f"Ticket Confirmed: {event['title']}",
        message=(
            f"Hi {user['full_name']}, your booking {booking['booking_id']} for {quantity}x "
            f"{target_tier['name']} is confirmed! Code: {booking['ticket_code']} | "
            f"Seats: {', '.join(seat_numbers)} | Venue: {event['venue_name']}, {event['city']} | "
            f"Total Paid: ${total_amount:.2f}."
        ),
        recipient=user["email"],
        event_id=event["event_id"],
    )

    # Automatic low-inventory SNS alert if tier or event runs low
    tier_remaining = parse_int(target_tier["capacity"]) - parse_int(target_tier["sold"])
    if tier_remaining <= LOW_INVENTORY_TIER_THRESHOLD or updated_event["occupancy_pct"] >= LOW_INVENTORY_EVENT_PCT:
        store.publish_notification(
            event_type="LOW_INVENTORY_ALERT",
            subject=f"Low Inventory: {event['title']}",
            message=(
                f"{target_tier['name']} has {tier_remaining} seat(s) left. "
                f"Overall occupancy is {updated_event['occupancy_pct']}%."
            ),
            recipient="organizers-topic",
            event_id=event["event_id"],
        )

    return (
        jsonify(
            {
                "message": "Tickets booked successfully!",
                "booking": booking,
                "event": updated_event,
                "notification": notification,
            }
        ),
        201,
    )


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@api_login_required
def api_cancel_booking(booking_id: str):
    user = get_current_user()
    with store._lock:
        booking = store.get_booking(booking_id)
        if not booking:
            return jsonify({"error": "Booking not found."}), 404
        if booking["user_id"] != user["user_id"] and user.get("role") not in {"organizer", "admin"}:
            return jsonify({"error": "You are not allowed to cancel this booking."}), 403
        if booking["status"] == "CANCELLED":
            return jsonify({"error": "This booking is already cancelled."}), 400
        if booking["status"] == "CHECKED_IN":
            return jsonify({"error": "Checked-in tickets cannot be cancelled."}), 400

        refund_amount, refund_pct = calculate_refund(
            booking.get("event_date", ""), parse_float(booking.get("total_amount", 0))
        )
        booking["status"] = "CANCELLED"
        booking["refund_amount"] = refund_amount
        booking["refund_pct"] = refund_pct
        booking["cancelled_at"] = utc_now_iso()
        store.save_booking(booking)

        # Release seats back to event inventory
        event = store.get_event(booking["event_id"])
        if event:
            for t in event.get("tiers", []):
                if t["tier_id"] == booking["tier_id"]:
                    t["sold"] = max(0, parse_int(t["sold"]) - parse_int(booking["quantity"]))
                    break
            event["updated_at"] = utc_now_iso()
            store.save_event(event)

    notification = store.publish_notification(
        event_type="BOOKING_CANCELLED",
        subject=f"Booking Cancelled: {booking['event_title']}",
        message=(
            f"Booking {booking['booking_id']} ({booking['quantity']} seat(s)) has been cancelled. "
            f"Refund eligible: ${refund_amount:.2f} ({refund_pct}%)."
        ),
        recipient=booking.get("user_email", user["email"]),
        event_id=booking["event_id"],
    )

    return jsonify(
        {
            "message": f"Booking cancelled. Estimated refund: ${refund_amount:.2f} ({refund_pct}%).",
            "booking": booking,
            "notification": notification,
        }
    )


@app.route("/api/tickets/verify", methods=["POST"])
@api_role_required("organizer", "admin")
def api_verify_ticket():
    data = request.get_json(silent=True) or {}
    code = str(data.get("ticket_code", "")).strip().upper()
    if not code:
        return jsonify({"error": "Please enter a ticket verification code."}), 400
    booking = store.get_booking_by_code(code)
    if not booking:
        return jsonify({"valid": False, "error": f"No ticket found for code '{code}'."}), 404
    return jsonify({"valid": booking["status"] == "CONFIRMED", "booking": booking})


@app.route("/api/tickets/checkin", methods=["POST"])
@api_role_required("organizer", "admin")
def api_checkin_ticket():
    data = request.get_json(silent=True) or {}
    code = str(data.get("ticket_code", "")).strip().upper()
    if not code:
        return jsonify({"error": "Ticket code is required."}), 400
    booking = store.get_booking_by_code(code)
    if not booking:
        return jsonify({"error": f"No ticket found for code '{code}'."}), 404
    if booking["status"] == "CANCELLED":
        return jsonify({"error": "Cannot check in a cancelled ticket."}), 400
    if booking["status"] == "CHECKED_IN":
        return jsonify({"error": f"Ticket already checked in at {booking.get('checked_in_at')}."}), 409

    booking["status"] = "CHECKED_IN"
    booking["checked_in_at"] = utc_now_iso()
    store.save_booking(booking)

    store.publish_notification(
        event_type="TICKET_CHECKED_IN",
        subject=f"Gate Check-In Confirmed: {booking['ticket_code']}",
        message=(
            f"{booking['user_name']} checked in ({booking['quantity']}x {booking['tier_name']}) "
            f"for {booking['event_title']} at {booking['venue_name']}."
        ),
        recipient=booking.get("user_email", "gate-ops"),
        event_id=booking["event_id"],
    )
    return jsonify({"message": "Gate check-in successful! Enjoy the match.", "booking": booking})


# =============================================================================
# REST API: Teams & Athlete Tournament Registration
# =============================================================================


@app.route("/api/teams", methods=["GET"])
def api_list_teams():
    event_id = request.args.get("event_id", "").strip() or None
    teams = store.list_teams(event_id=event_id)
    return jsonify({"teams": teams, "count": len(teams)})


@app.route("/api/teams", methods=["POST"])
@api_login_required
def api_register_team():
    user = get_current_user()
    data = request.get_json(silent=True) or {}
    event_id = str(data.get("event_id", "")).strip()
    team_name = str(data.get("team_name", "")).strip()
    captain_name = str(data.get("captain_name", "")).strip()
    captain_email = str(data.get("captain_email", "")).strip().lower()
    contact_phone = str(data.get("contact_phone", "")).strip()
    roster_size = parse_int(data.get("roster_size", 0))
    division = str(data.get("division", "Open Division")).strip()
    notes = str(data.get("notes", "")).strip()

    if len(team_name) < 2:
        return jsonify({"error": "Team or athlete name must be at least 2 characters."}), 400
    if len(captain_name) < 2:
        return jsonify({"error": "Captain / lead name is required."}), 400
    if not EMAIL_RE.match(captain_email):
        return jsonify({"error": "A valid captain email address is required."}), 400
    if roster_size < 1 or roster_size > 40:
        return jsonify({"error": "Roster size must be between 1 and 40."}), 400

    event = store.get_event(event_id)
    if not event:
        return jsonify({"error": "Selected event does not exist."}), 404
    if not event.get("registration_open", True) or event.get("status") in {"CANCELLED", "COMPLETED"}:
        return jsonify({"error": "Team registration is currently closed for this event."}), 400

    existing_teams = store.list_teams(event_id=event_id)
    if len(existing_teams) >= parse_int(event.get("max_teams", 12), 12):
        status = "WAITLISTED"
    else:
        status = "PENDING"

    team = {
        "team_id": f"tm-{uuid.uuid4().hex[:8]}",
        "event_id": event["event_id"],
        "event_title": event["title"],
        "team_name": team_name,
        "sport": event["sport"],
        "captain_name": captain_name,
        "captain_email": captain_email,
        "contact_phone": contact_phone or "Not provided",
        "roster_size": roster_size,
        "division": division or "Open Division",
        "status": status,
        "registered_by": user["user_id"],
        "notes": notes,
        "created_at": utc_now_iso(),
    }
    saved = store.save_team(team)

    store.publish_notification(
        event_type="TEAM_REGISTRATION_SUBMITTED",
        subject=f"Team Registration ({status}): {team_name}",
        message=(
            f"{team_name} ({roster_size} athlete(s), {division}) registered for {event['title']}. "
            f"Captain: {captain_name} ({captain_email}). Current status: {status}."
        ),
        recipient=captain_email,
        event_id=event["event_id"],
    )

    return (
        jsonify(
            {
                "message": f"Registration submitted with status: {status}.",
                "team": saved,
            }
        ),
        201,
    )


@app.route("/api/teams/<team_id>", methods=["PUT"])
@api_role_required("organizer", "admin")
def api_update_team(team_id: str):
    team = store.get_team(team_id)
    if not team:
        return jsonify({"error": "Team registration not found."}), 404
    data = request.get_json(silent=True) or {}
    new_status = str(data.get("status", "")).strip().upper()
    if new_status not in VALID_TEAM_STATUSES:
        return jsonify({"error": f"Status must be one of: {', '.join(sorted(VALID_TEAM_STATUSES))}."}), 400

    team["status"] = new_status
    if "notes" in data:
        team["notes"] = str(data["notes"]).strip()
    team["updated_at"] = utc_now_iso()
    saved = store.save_team(team)

    store.publish_notification(
        event_type="TEAM_STATUS_UPDATED",
        subject=f"Registration {new_status}: {team['team_name']}",
        message=(
            f"Your registration for '{team['team_name']}' in {team['event_title']} "
            f"has been updated to {new_status}."
        ),
        recipient=team.get("captain_email", "team-captain"),
        event_id=team["event_id"],
    )
    return jsonify({"message": f"Team status updated to {new_status}.", "team": saved})


@app.route("/api/teams/<team_id>", methods=["DELETE"])
@api_role_required("organizer", "admin")
def api_delete_team(team_id: str):
    team = store.get_team(team_id)
    if not team:
        return jsonify({"error": "Team registration not found."}), 404
    store.delete_team(team_id, event_id=team["event_id"])
    return jsonify({"message": "Team registration deleted."})


# =============================================================================
# REST API: Venues CRUD
# =============================================================================


@app.route("/api/venues", methods=["GET"])
def api_list_venues():
    venues = store.list_venues()
    events = store.list_events()
    for v in venues:
        v["upcoming_events_count"] = sum(
            1 for e in events if e.get("venue_id") == v["venue_id"] and e.get("status") != "CANCELLED"
        )
    return jsonify({"venues": venues, "count": len(venues)})


@app.route("/api/venues", methods=["POST"])
@api_role_required("organizer", "admin")
def api_create_venue():
    data = request.get_json(silent=True) or {}
    name = str(data.get("name", "")).strip()
    city = str(data.get("city", "")).strip()
    state = str(data.get("state", "")).strip()
    capacity = parse_int(data.get("capacity", 0))
    surface_type = str(data.get("surface_type", "Multi-Purpose")).strip()
    gates = str(data.get("gates", "Gates 1–6")).strip()
    address = str(data.get("address", "")).strip()
    description = str(data.get("description", "")).strip()
    facilities_raw = data.get("facilities", [])
    if isinstance(facilities_raw, str):
        facilities = [f.strip() for f in facilities_raw.split(",") if f.strip()]
    else:
        facilities = [str(f).strip() for f in facilities_raw if str(f).strip()]

    if len(name) < 3 or len(city) < 2:
        return jsonify({"error": "Venue name and city are required."}), 400
    if capacity < 100:
        return jsonify({"error": "Venue capacity must be at least 100."}), 400

    venue = {
        "venue_id": f"ven-{uuid.uuid4().hex[:6]}",
        "name": name,
        "city": city,
        "state": state or "India",
        "capacity": capacity,
        "surface_type": surface_type,
        "gates": gates,
        "facilities": facilities or ["QR Entry Gates", "VIP Lounges"],
        "address": address or f"{city}",
        "description": description or f"Modern sports venue in {city}.",
        "created_at": utc_now_iso(),
    }
    saved = store.save_venue(venue)
    return jsonify({"message": "Venue added successfully.", "venue": saved}), 201


@app.route("/api/venues/<venue_id>", methods=["DELETE"])
@api_role_required("admin")
def api_delete_venue(venue_id: str):
    venue = store.get_venue(venue_id)
    if not venue:
        return jsonify({"error": "Venue not found."}), 404
    linked = [e for e in store.list_events() if e.get("venue_id") == venue_id]
    if linked:
        return jsonify({"error": f"Cannot delete venue linked to {len(linked)} active event(s)."}), 409
    store.delete_venue(venue_id)
    return jsonify({"message": "Venue removed successfully."})


# =============================================================================
# REST API: SNS Notifications & Organizer Broadcasts
# =============================================================================


@app.route("/api/notifications", methods=["GET"])
@api_login_required
def api_list_notifications():
    user = get_current_user()
    limit = min(200, max(10, parse_int(request.args.get("limit", 50), 50)))
    notes = store.list_notifications(limit=limit)
    if user.get("role") not in {"organizer", "admin"}:
        # Fans see global broadcasts and their own alerts
        notes = [
            n
            for n in notes
            if n.get("recipient") in {user["email"], "all-event-subscribers", "sportsphere-subscribers"}
        ]
    return jsonify({"notifications": notes, "mode": store.mode, "sns_configured": bool(SNS_TOPIC_ARN)})


@app.route("/api/notifications/broadcast", methods=["POST"])
@api_role_required("organizer", "admin")
def api_broadcast_notification():
    data = request.get_json(silent=True) or {}
    subject = str(data.get("subject", "")).strip()
    message = str(data.get("message", "")).strip()
    event_id = str(data.get("event_id", "GLOBAL")).strip() or "GLOBAL"
    recipient = str(data.get("recipient", "all-event-subscribers")).strip()

    if len(subject) < 4 or len(message) < 8:
        return jsonify({"error": "Please provide a clear subject and announcement message."}), 400

    record = store.publish_notification(
        event_type="EVENT_BROADCAST",
        subject=subject,
        message=message,
        recipient=recipient,
        event_id=event_id,
    )
    return jsonify({"message": "Notification dispatched via SNS pipeline.", "notification": record}), 201


# =============================================================================
# REST API: Analytics & Demo Reset
# =============================================================================


@app.route("/api/analytics", methods=["GET"])
@api_role_required("organizer", "admin")
def api_analytics():
    events = store.list_events()
    bookings = store.list_bookings()
    teams = store.list_teams()
    notifications = store.list_notifications(limit=200)

    active_bookings = [b for b in bookings if b.get("status") in {"CONFIRMED", "CHECKED_IN"}]
    cancelled_bookings = [b for b in bookings if b.get("status") == "CANCELLED"]

    gross_revenue = round(sum(parse_float(b.get("total_amount", 0)) for b in active_bookings), 2)
    refunds_total = round(sum(parse_float(b.get("refund_amount", 0)) for b in cancelled_bookings), 2)
    tickets_sold = sum(e.get("total_sold", 0) for e in events)
    total_capacity = sum(e.get("total_capacity", 0) for e in events)
    avg_occupancy = round((tickets_sold / total_capacity) * 100, 1) if total_capacity else 0.0

    # Estimated catalog revenue based on seats sold across tiers + booking revenue
    revenue_by_sport: Dict[str, float] = {}
    seats_by_sport: Dict[str, int] = {}
    for ev in events:
        sp = ev.get("sport", "Other")
        ev_rev = sum(parse_float(t.get("price", 0)) * parse_int(t.get("sold", 0)) for t in ev.get("tiers", []))
        revenue_by_sport[sp] = round(revenue_by_sport.get(sp, 0.0) + ev_rev, 2)
        seats_by_sport[sp] = seats_by_sport.get(sp, 0) + ev.get("total_sold", 0)

    top_events = sorted(events, key=lambda e: e.get("occupancy_pct", 0), reverse=True)[:5]

    return jsonify(
        {
            "summary": {
                "total_events": len(events),
                "total_venues": len(store.list_venues()),
                "tickets_sold": tickets_sold,
                "total_capacity": total_capacity,
                "avg_occupancy_pct": avg_occupancy,
                "confirmed_bookings": sum(1 for b in bookings if b.get("status") == "CONFIRMED"),
                "checked_in_bookings": sum(1 for b in bookings if b.get("status") == "CHECKED_IN"),
                "cancelled_bookings": len(cancelled_bookings),
                "booking_revenue": gross_revenue,
                "refunds_issued": refunds_total,
                "estimated_box_office": round(sum(revenue_by_sport.values()), 2),
                "teams_total": len(teams),
                "teams_pending": sum(1 for t in teams if t.get("status") == "PENDING"),
                "sns_notifications": len(notifications),
            },
            "revenue_by_sport": [
                {"sport": sp, "revenue": val, "seats_sold": seats_by_sport.get(sp, 0)}
                for sp, val in sorted(revenue_by_sport.items(), key=lambda x: x[1], reverse=True)
            ],
            "top_events": [
                {
                    "event_id": e["event_id"],
                    "title": e["title"],
                    "sport": e["sport"],
                    "sold": e["total_sold"],
                    "capacity": e["total_capacity"],
                    "occupancy_pct": e["occupancy_pct"],
                    "status": e["status"],
                }
                for e in top_events
            ],
            "mode": store.mode,
        }
    )


@app.route("/api/admin/reset-demo", methods=["POST"])
@api_role_required("admin")
def api_reset_demo():
    try:
        counts = store.reset_demo_data()
        return jsonify({"message": "Local demo database reset to initial state.", "counts": counts})
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 400


# =============================================================================
# Entrypoint
# =============================================================================

if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").lower() in {"1", "true", "yes"}
    logger.info("Starting SportSphere on http://%s:%d (mode=%s)", host, port, store.mode)
    app.run(host=host, port=port, debug=debug)
