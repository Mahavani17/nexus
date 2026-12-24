"""
CraveCloud - Next-Gen Online Food Delivery Platform
Powered by Python, Flask, Boto3, Amazon EC2, DynamoDB, IAM, and SNS.

All backend application logic is intentionally consolidated in this single module
(app.py). Strictly follows AWS IAM best practices: ZERO hardcoded credentials.
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError, NoCredentialsError
from flask import (
    Flask,
    abort,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Logging & Paths
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DB_PATH = INSTANCE_DIR / "demo_data.json"

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("cravecloud")

# ---------------------------------------------------------------------------
# Non-Secret Environment Configuration
# ---------------------------------------------------------------------------
APP_MODE = os.environ.get("APP_MODE", "auto").strip().lower()
AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

TABLE_NAMES = {
    "users": os.environ.get("DYNAMODB_TABLE_USERS", "CraveCloud_Users").strip(),
    "restaurants": os.environ.get("DYNAMODB_TABLE_RESTAURANTS", "CraveCloud_Restaurants").strip(),
    "menu_items": os.environ.get("DYNAMODB_TABLE_MENU_ITEMS", "CraveCloud_MenuItems").strip(),
    "orders": os.environ.get("DYNAMODB_TABLE_ORDERS", "CraveCloud_Orders").strip(),
    "reviews": os.environ.get("DYNAMODB_TABLE_REVIEWS", "CraveCloud_Reviews").strip(),
    "notifications": os.environ.get("DYNAMODB_TABLE_NOTIFICATIONS", "CraveCloud_Notifications").strip(),
    "promos": os.environ.get("DYNAMODB_TABLE_PROMOS", "CraveCloud_PromoCodes").strip(),
}

ORDER_STATUSES = [
    "Placed",
    "Confirmed",
    "Preparing",
    "Out for Delivery",
    "Delivered",
    "Cancelled",
]
ACTIVE_ORDER_FLOW = ["Placed", "Confirmed", "Preparing", "Out for Delivery", "Delivered"]
VALID_STATUS_TRANSITIONS = {
    "Placed": ["Confirmed", "Cancelled"],
    "Confirmed": ["Preparing", "Cancelled"],
    "Preparing": ["Out for Delivery", "Cancelled"],
    "Out for Delivery": ["Delivered"],
    "Delivered": [],
    "Cancelled": [],
}
STATUS_TO_SNS_EVENT = {
    "Placed": "ORDER_PLACED",
    "Confirmed": "ORDER_CONFIRMED",
    "Preparing": "ORDER_PREPARING",
    "Out for Delivery": "ORDER_OUT_FOR_DELIVERY",
    "Delivered": "ORDER_DELIVERED",
    "Cancelled": "ORDER_CANCELLED",
}
TAX_RATE = 0.05  # 5% GST
CUISINES = ["Indian", "Italian", "Japanese", "Burgers", "Healthy", "Desserts"]

# ---------------------------------------------------------------------------
# Flask App Setup
# ---------------------------------------------------------------------------
app = Flask(__name__, template_folder="templates", static_folder="static")
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or os.urandom(32).hex()
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    JSON_SORT_KEYS=False,
    PERMANENT_SESSION_LIFETIME=timedelta(days=7),
)


# ---------------------------------------------------------------------------
# General Helpers
# ---------------------------------------------------------------------------
def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat(timespec="seconds").replace("+00:00", "Z")


def gen_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def sanitize_str(value: Any, max_len: int = 500) -> str:
    if value is None:
        return ""
    return str(value).strip()[:max_len]


def safe_float(value: Any, default: float = 0.0, minimum: Optional[float] = None, maximum: Optional[float] = None) -> float:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return default
    if minimum is not None and num < minimum:
        num = minimum
    if maximum is not None and num > maximum:
        num = maximum
    return round(num, 2)


def safe_int(value: Any, default: int = 0, minimum: Optional[int] = None, maximum: Optional[int] = None) -> int:
    try:
        num = int(float(value))
    except (TypeError, ValueError):
        return default
    if minimum is not None and num < minimum:
        num = minimum
    if maximum is not None and num > maximum:
        num = maximum
    return num


def is_valid_email(email: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email or ""))


def is_valid_phone(phone: str) -> bool:
    digits = re.sub(r"\D", "", phone or "")
    return 7 <= len(digits) <= 15


def to_dynamodb(obj: Any) -> Any:
    """Convert Python floats to Decimal recursively for DynamoDB."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 4)))
    if isinstance(obj, dict):
        return {k: to_dynamodb(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_dynamodb(v) for v in obj]
    return obj


def from_dynamodb(obj: Any) -> Any:
    """Convert DynamoDB Decimals back to int/float recursively for JSON."""
    if isinstance(obj, Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb(v) for v in obj]
    return obj


def public_user(user: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not user:
        return None
    return {k: v for k, v in user.items() if k != "password_hash"}


def slug_status(status: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (status or "").lower()).strip("-")


# ---------------------------------------------------------------------------
# Seed Data Factory (Domain-Specific: Online Food Delivery)
# ---------------------------------------------------------------------------
def build_seed_data() -> Dict[str, Any]:
    now = utc_now()

    def ts(minutes_ago: int) -> str:
        return (now - timedelta(minutes=minutes_ago)).isoformat(timespec="seconds").replace("+00:00", "Z")

    users = [
        {
            "user_id": "usr-customer-1",
            "name": "Aarav Sharma",
            "email": "customer@cravecloud.demo",
            "phone": "+91 98765 43210",
            "role": "customer",
            "address": "42 Indiranagar 100 Feet Rd, Bengaluru 560038",
            "password_hash": generate_password_hash("Customer@123"),
            "created_at": ts(43200),
            "sms_opt_in": True,
        },
        {
            "user_id": "usr-partner-1",
            "name": "Priya Nair",
            "email": "partner@cravecloud.demo",
            "phone": "+91 98220 11223",
            "role": "partner",
            "address": "18 Koramangala 4th Block, Bengaluru 560034",
            "password_hash": generate_password_hash("Partner@123"),
            "created_at": ts(50000),
            "sms_opt_in": True,
        },
        {
            "user_id": "usr-admin-1",
            "name": "Rohan Verma",
            "email": "admin@cravecloud.demo",
            "phone": "+91 99000 55443",
            "role": "admin",
            "address": "CraveCloud HQ, MG Road, Bengaluru 560001",
            "password_hash": generate_password_hash("Admin@123"),
            "created_at": ts(60000),
            "sms_opt_in": True,
        },
    ]

    restaurants = [
        {
            "restaurant_id": "rest-spice-atelier",
            "name": "Spice Atelier & Dum House",
            "cuisine": "Indian",
            "tagline": "Slow-cooked Hyderabadi biryanis & charred tandoor classics",
            "description": "Royal kitchen crafting saffron-infused dum biryanis, silky makhani gravies, and clay-oven kebabs with fresh whole spices ground daily.",
            "rating": 4.8,
            "review_count": 342,
            "delivery_time_min": 25,
            "delivery_fee": 35.0,
            "min_order": 199.0,
            "price_for_two": 700,
            "area": "Indiranagar",
            "address": "77 12th Main Rd, Indiranagar, Bengaluru",
            "image_url": "/static/images/indian-biryani.svg",
            "is_open": True,
            "is_pure_veg": False,
            "is_featured": True,
            "owner_id": "usr-partner-1",
            "tags": ["Bestseller", "Dum Biryani", "Tandoor", "Late Night"],
            "created_at": ts(30000),
        },
        {
            "restaurant_id": "rest-napoli-hearth",
            "name": "Napoli Wood-Fired Hearth",
            "cuisine": "Italian",
            "tagline": "72-hour fermented sourdough Neapolitan pizzas & handmade pasta",
            "description": "San Marzano tomatoes, creamy fior di latte mozzarella, and blistering 450°C stone-oven crusts delivered piping hot.",
            "rating": 4.7,
            "review_count": 218,
            "delivery_time_min": 28,
            "delivery_fee": 40.0,
            "min_order": 249.0,
            "price_for_two": 850,
            "area": "Koramangala",
            "address": "14 80 Feet Rd, Koramangala 4th Block, Bengaluru",
            "image_url": "/static/images/artisan-pizza.svg",
            "is_open": True,
            "is_pure_veg": False,
            "is_featured": True,
            "owner_id": "usr-partner-1",
            "tags": ["Wood-Fired", "Sourdough", "Chef Special"],
            "created_at": ts(28000),
        },
        {
            "restaurant_id": "rest-kuro-sushi",
            "name": "Kuro Izakaya & Sushi Bar",
            "cuisine": "Japanese",
            "tagline": "Precision nigiri, crispy tempura rolls & rich tonkotsu ramen",
            "description": "Sashimi-grade fish flown in fresh, balanced aged sushi rice, and smoky robata skewers boxed in chill-locked eco packaging.",
            "rating": 4.9,
            "review_count": 164,
            "delivery_time_min": 32,
            "delivery_fee": 50.0,
            "min_order": 349.0,
            "price_for_two": 1200,
            "area": "Lavelle Road",
            "address": "9 Lavelle Road, Shanthala Nagar, Bengaluru",
            "image_url": "/static/images/sushi-platter.svg",
            "is_open": True,
            "is_pure_veg": False,
            "is_featured": True,
            "owner_id": "usr-admin-1",
            "tags": ["Top Rated", "Sushi", "Premium"],
            "created_at": ts(25000),
        },
        {
            "restaurant_id": "rest-brioche-smash",
            "name": "Brioche & Ember Smashburgers",
            "cuisine": "Burgers",
            "tagline": "Lacy-edge double smash burgers, truffle fries & thick shakes",
            "description": "House-baked butter brioche buns stacked with seared patties, aged cheddar, house pickles, and smoky ember aioli.",
            "rating": 4.6,
            "review_count": 289,
            "delivery_time_min": 22,
            "delivery_fee": 30.0,
            "min_order": 179.0,
            "price_for_two": 550,
            "area": "HSR Layout",
            "address": "104 27th Main Rd, HSR Layout Sector 1, Bengaluru",
            "image_url": "/static/images/smash-burger.svg",
            "is_open": True,
            "is_pure_veg": False,
            "is_featured": True,
            "owner_id": "usr-partner-1",
            "tags": ["Fast Delivery", "Comfort", "Combo Deals"],
            "created_at": ts(22000),
        },
        {
            "restaurant_id": "rest-verde-bowls",
            "name": "Verde Kitchen & Grain Bowls",
            "cuisine": "Healthy",
            "tagline": "Macro-balanced Mediterranean bowls, cold-pressed juices & wraps",
            "description": "Farm-fresh greens, tri-color quinoa, roasted heirloom vegetables, silky hummus, and herbed proteins built for clean energy.",
            "rating": 4.7,
            "review_count": 143,
            "delivery_time_min": 20,
            "delivery_fee": 25.0,
            "min_order": 199.0,
            "price_for_two": 600,
            "area": "Whitefield",
            "address": "56 ITPL Main Rd, Brookefield, Bengaluru",
            "image_url": "/static/images/healthy-bowl.svg",
            "is_open": True,
            "is_pure_veg": False,
            "is_featured": False,
            "owner_id": "usr-admin-1",
            "tags": ["High Protein", "Fresh", "Low Cal"],
            "created_at": ts(20000),
        },
        {
            "restaurant_id": "rest-velvet-patisserie",
            "name": "Velvet Cocoa Patisserie",
            "cuisine": "Desserts",
            "tagline": "Molten lava cakes, small-batch gelato & Belgian pastry boxes",
            "description": "Hand-tempered single-origin dark chocolate bakes, mascarpone tiramisu, and artisanal tarts crafted to celebrate every craving.",
            "rating": 4.9,
            "review_count": 197,
            "delivery_time_min": 24,
            "delivery_fee": 30.0,
            "min_order": 149.0,
            "price_for_two": 450,
            "area": "Jayanagar",
            "address": "22 11th Main Rd, Jayanagar 4th Block, Bengaluru",
            "image_url": "/static/images/lava-dessert.svg",
            "is_open": True,
            "is_pure_veg": True,
            "is_featured": False,
            "owner_id": "usr-admin-1",
            "tags": ["Pure Veg", "Artisanal", "Sweet Tooth"],
            "created_at": ts(18000),
        },
    ]

    menu_items = [
        # Spice Atelier & Dum House
        {
            "restaurant_id": "rest-spice-atelier",
            "item_id": "item-sa-1",
            "name": "Royal Hyderabadi Chicken Dum Biryani",
            "description": "Long-grain aged basmati layered with saffron, mint, caramelized onions, and succulent spiced chicken. Served with mirchi ka salan and burhani raita.",
            "category": "Biryanis",
            "price": 349.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Medium",
            "prep_time_min": 18,
            "calories": 680,
            "available": True,
            "image_url": "/static/images/indian-biryani.svg",
        },
        {
            "restaurant_id": "rest-spice-atelier",
            "item_id": "item-sa-2",
            "name": "Subz Zafrani Dum Biryani",
            "description": "Char-grilled paneer, baby potatoes, and seasonal vegetables sealed under pastry dough with saffron milk and aromatic garam masala.",
            "category": "Biryanis",
            "price": 289.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Medium",
            "prep_time_min": 16,
            "calories": 560,
            "available": True,
            "image_url": "/static/images/indian-biryani.svg",
        },
        {
            "restaurant_id": "rest-spice-atelier",
            "item_id": "item-sa-3",
            "name": "Smoked Butter Chicken Masala",
            "description": "Tandoor-roasted chicken tikka simmered in velvety tomato-cashew gravy finished with kasuri methi and cultured butter.",
            "category": "Mains",
            "price": 379.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 15,
            "calories": 610,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-spice-atelier",
            "item_id": "item-sa-4",
            "name": "Charred Paneer Tikka Angara",
            "description": "Smoky hung-curd marinated cottage cheese cubes grilled over live charcoal with bell peppers and mint chutney.",
            "category": "Starters",
            "price": 269.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Hot",
            "prep_time_min": 14,
            "calories": 380,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-spice-atelier",
            "item_id": "item-sa-5",
            "name": "Garlic Truffle Butter Naan (2 pcs)",
            "description": "Hand-stretched tandoor flatbread brushed with roasted garlic, sea salt, and aromatic butter.",
            "category": "Breads",
            "price": 129.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 8,
            "calories": 310,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-spice-atelier",
            "item_id": "item-sa-6",
            "name": "Mango Kesar Lassi",
            "description": "Chilled thick yogurt whipped with Alphonso mango pulp, saffron strands, and crushed pistachios.",
            "category": "Beverages",
            "price": 119.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 5,
            "calories": 240,
            "available": True,
            "image_url": "",
        },
        # Napoli Wood-Fired Hearth
        {
            "restaurant_id": "rest-napoli-hearth",
            "item_id": "item-nh-1",
            "name": "Classic Margherita DOP (11\")",
            "description": "Crushed San Marzano tomato sauce, fior di latte mozzarella, fresh sweet basil, and extra virgin olive oil on blistered sourdough.",
            "category": "Wood-Fired Pizzas",
            "price": 399.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 14,
            "calories": 720,
            "available": True,
            "image_url": "/static/images/artisan-pizza.svg",
        },
        {
            "restaurant_id": "rest-napoli-hearth",
            "item_id": "item-nh-2",
            "name": "Spicy Diavola Pepperoni (11\")",
            "description": "Crisp pepperoni cups, fiery Calabrian chili honey, mozzarella, and oregano baked at 450°C.",
            "category": "Wood-Fired Pizzas",
            "price": 499.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Hot",
            "prep_time_min": 15,
            "calories": 890,
            "available": True,
            "image_url": "/static/images/artisan-pizza.svg",
        },
        {
            "restaurant_id": "rest-napoli-hearth",
            "item_id": "item-nh-3",
            "name": "Wild Mushroom Truffle Funghi (11\")",
            "description": "White garlic crema, roasted shiitake & cremini mushrooms, thyme, aged parmesan, and white truffle oil.",
            "category": "Wood-Fired Pizzas",
            "price": 449.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 15,
            "calories": 780,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-napoli-hearth",
            "item_id": "item-nh-4",
            "name": "Creamy Arrabbiata Burrata Penne",
            "description": "Al dente bronze-die penne tossed in smoky chili-tomato reduction topped with a whole fresh burrata.",
            "category": "Handmade Pasta",
            "price": 369.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Medium",
            "prep_time_min": 16,
            "calories": 640,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-napoli-hearth",
            "item_id": "item-nh-5",
            "name": "Garlic Rosemary Dough Balls",
            "description": "Warm blistered sourdough bites tossed in herb butter with warm marinara dip.",
            "category": "Sides",
            "price": 179.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 10,
            "calories": 390,
            "available": True,
            "image_url": "",
        },
        # Kuro Izakaya & Sushi Bar
        {
            "restaurant_id": "rest-kuro-sushi",
            "item_id": "item-ks-1",
            "name": "Chef's Signature Salmon & Dragon Platter",
            "description": "12 pieces featuring seared salmon nigiri, crispy prawn dragon rolls, avocado maki, pickled ginger, and fresh wasabi.",
            "category": "Sushi Platters",
            "price": 699.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 18,
            "calories": 540,
            "available": True,
            "image_url": "/static/images/sushi-platter.svg",
        },
        {
            "restaurant_id": "rest-kuro-sushi",
            "item_id": "item-ks-2",
            "name": "Crispy Avocado & Asparagus Roll (8 pcs)",
            "description": "Tempura asparagus, cream cheese, ripe avocado, toasted sesame, and sweet unagi glaze.",
            "category": "Sushi Rolls",
            "price": 379.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 14,
            "calories": 420,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-kuro-sushi",
            "item_id": "item-ks-3",
            "name": "Spicy Tuna Volcano Maki (8 pcs)",
            "description": "Hand-chopped tuna mixed with sriracha mayo, crispy tempura flakes, scallion, and tobiko.",
            "category": "Sushi Rolls",
            "price": 469.0,
            "is_veg": False,
            "is_bestseller": False,
            "spice_level": "Hot",
            "prep_time_min": 15,
            "calories": 470,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-kuro-sushi",
            "item_id": "item-ks-4",
            "name": "Miso Shiitake Comfort Ramen",
            "description": "12-hour umami broth, springy wheat noodles, charred bok choy, sweet corn, soft egg, and chili oil.",
            "category": "Ramen",
            "price": 429.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Medium",
            "prep_time_min": 16,
            "calories": 510,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-kuro-sushi",
            "item_id": "item-ks-5",
            "name": "Sea-Salt Steamed Edamame",
            "description": "Tender young soybeans lightly tossed with flaky sea salt and togarashi dust.",
            "category": "Starters",
            "price": 199.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 6,
            "calories": 190,
            "available": True,
            "image_url": "",
        },
        # Brioche & Ember Smashburgers
        {
            "restaurant_id": "rest-brioche-smash",
            "item_id": "item-bs-1",
            "name": "Double Cheddar Ember Smash Burger",
            "description": "Two lacy seared patties, double aged cheddar, caramelized onions, crisp pickles, and smoky ember sauce on toasted brioche.",
            "category": "Smash Burgers",
            "price": 299.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 12,
            "calories": 760,
            "available": True,
            "image_url": "/static/images/smash-burger.svg",
        },
        {
            "restaurant_id": "rest-brioche-smash",
            "item_id": "item-bs-2",
            "name": "Nashville Hot Crispy Chicken Burger",
            "description": "Buttermilk-brined chicken thigh glazed in fiery cayenne oil, chilled slaw, and house ranch pickles.",
            "category": "Smash Burgers",
            "price": 279.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Hot",
            "prep_time_min": 12,
            "calories": 710,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-brioche-smash",
            "item_id": "item-bs-3",
            "name": "Crispy Truffle Mushroom Bean Melt",
            "description": "Savory wild mushroom & black bean smash patty, melted Swiss, arugula, and garlic truffle mayo.",
            "category": "Smash Burgers",
            "price": 249.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 11,
            "calories": 580,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-brioche-smash",
            "item_id": "item-bs-4",
            "name": "Parmesan Truffle Crinkle Fries",
            "description": "Golden crispy fries dusted with rosemary sea salt, parmesan shavings, and truffle aioli dip.",
            "category": "Sides",
            "price": 159.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 8,
            "calories": 410,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-brioche-smash",
            "item_id": "item-bs-5",
            "name": "Salted Caramel Malt Shake",
            "description": "Thick hand-spun vanilla bean ice cream blended with burnt caramel and toasted sea salt.",
            "category": "Shakes",
            "price": 189.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 5,
            "calories": 460,
            "available": True,
            "image_url": "",
        },
        # Verde Kitchen & Grain Bowls
        {
            "restaurant_id": "rest-verde-bowls",
            "item_id": "item-vb-1",
            "name": "Mediterranean Herb Chicken Quinoa Bowl",
            "description": "Grilled lemon-oregano chicken, tri-color quinoa, Hass avocado, roasted bell peppers, whipped hummus, and tahini drizzle.",
            "category": "Grain Bowls",
            "price": 329.0,
            "is_veg": False,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 12,
            "calories": 520,
            "available": True,
            "image_url": "/static/images/healthy-bowl.svg",
        },
        {
            "restaurant_id": "rest-verde-bowls",
            "item_id": "item-vb-2",
            "name": "Crispy Falafel & Harissa Harvest Bowl",
            "description": "Herb chickpea falafel, pearl couscous, pickled red cabbage, cherry tomatoes, cucumber, and pomegranate molasses.",
            "category": "Grain Bowls",
            "price": 289.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Medium",
            "prep_time_min": 11,
            "calories": 480,
            "available": True,
            "image_url": "/static/images/healthy-bowl.svg",
        },
        {
            "restaurant_id": "rest-verde-bowls",
            "item_id": "item-vb-3",
            "name": "Grilled Halloumi & Avocado Wrap",
            "description": "Warm whole-wheat flatbread rolled with seared halloumi, baby spinach, sun-dried tomato pesto, and crisp cucumber.",
            "category": "Wraps",
            "price": 269.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 10,
            "calories": 440,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-verde-bowls",
            "item_id": "item-vb-4",
            "name": "Cold-Pressed Emerald Detox Juice",
            "description": "Slow-pressed green apple, cucumber, celery, ginger, spinach, and zesty lime. Zero added sugar.",
            "category": "Juices",
            "price": 149.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 4,
            "calories": 110,
            "available": True,
            "image_url": "",
        },
        # Velvet Cocoa Patisserie
        {
            "restaurant_id": "rest-velvet-patisserie",
            "item_id": "item-vp-1",
            "name": "Molten Dark Chocolate Lava Cake",
            "description": "70% Belgian dark chocolate sponge with a warm flowing ganache center, paired with vanilla bean gelato and fresh berries.",
            "category": "Signature Cakes",
            "price": 249.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 10,
            "calories": 490,
            "available": True,
            "image_url": "/static/images/lava-dessert.svg",
        },
        {
            "restaurant_id": "rest-velvet-patisserie",
            "item_id": "item-vp-2",
            "name": "Classic Espresso Mascarpone Tiramisu",
            "description": "Espresso-soaked savoiardi layered with whipped mascarpone cream and bittersweet Dutch cocoa dusting.",
            "category": "Chilled Desserts",
            "price": 269.0,
            "is_veg": True,
            "is_bestseller": True,
            "spice_level": "Mild",
            "prep_time_min": 5,
            "calories": 380,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-velvet-patisserie",
            "item_id": "item-vp-3",
            "name": "Assorted Artisan Macaron Box (6 pcs)",
            "description": "French almond meringue shells filled with raspberry rose, pistachio, salted caramel, and dark hazelnut ganache.",
            "category": "Gift Boxes",
            "price": 329.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 5,
            "calories": 420,
            "available": True,
            "image_url": "",
        },
        {
            "restaurant_id": "rest-velvet-patisserie",
            "item_id": "item-vp-4",
            "name": "Hazelnut Praline Iced Latte",
            "description": "Double-shot specialty espresso over oat milk and toasted Piedmont hazelnut syrup.",
            "category": "Coffee",
            "price": 179.0,
            "is_veg": True,
            "is_bestseller": False,
            "spice_level": "Mild",
            "prep_time_min": 4,
            "calories": 190,
            "available": True,
            "image_url": "",
        },
    ]

    promos = [
        {
            "code": "CLOUD20",
            "title": "20% Off Cloud Launch",
            "description": "Get 20% off orders above ₹399 (max discount ₹150)",
            "discount_type": "percent",
            "discount_value": 20,
            "min_order": 399.0,
            "max_discount": 150.0,
            "active": True,
        },
        {
            "code": "FIRST50",
            "title": "Flat ₹100 Off",
            "description": "Flat ₹100 off your meal on orders above ₹299",
            "discount_type": "flat",
            "discount_value": 100.0,
            "min_order": 299.0,
            "max_discount": 100.0,
            "active": True,
        },
        {
            "code": "FREEDEL",
            "title": "Free Delivery",
            "description": "Zero delivery fee on orders above ₹199",
            "discount_type": "free_delivery",
            "discount_value": 0,
            "min_order": 199.0,
            "max_discount": 60.0,
            "active": True,
        },
    ]

    orders = [
        {
            "order_id": "ord-1001",
            "user_id": "usr-customer-1",
            "customer_name": "Aarav Sharma",
            "customer_email": "customer@cravecloud.demo",
            "customer_phone": "+91 98765 43210",
            "restaurant_id": "rest-spice-atelier",
            "restaurant_name": "Spice Atelier & Dum House",
            "items": [
                {"item_id": "item-sa-1", "name": "Royal Hyderabadi Chicken Dum Biryani", "price": 349.0, "qty": 1, "is_veg": False},
                {"item_id": "item-sa-5", "name": "Garlic Truffle Butter Naan (2 pcs)", "price": 129.0, "qty": 1, "is_veg": True},
            ],
            "subtotal": 478.0,
            "delivery_fee": 35.0,
            "tax": 23.9,
            "discount": 95.6,
            "tip": 20.0,
            "total": 461.3,
            "promo_code": "CLOUD20",
            "payment_method": "UPI",
            "delivery_address": "42 Indiranagar 100 Feet Rd, Bengaluru 560038",
            "instructions": "Leave at lobby desk if unreachable.",
            "status": "Delivered",
            "status_history": [
                {"status": "Placed", "timestamp": ts(180), "note": "Order received by CraveCloud."},
                {"status": "Confirmed", "timestamp": ts(175), "note": "Spice Atelier accepted your order."},
                {"status": "Preparing", "timestamp": ts(165), "note": "Chefs are slow-cooking your dum biryani."},
                {"status": "Out for Delivery", "timestamp": ts(148), "note": "Rider Karthik picked up your order."},
                {"status": "Delivered", "timestamp": ts(132), "note": "Delivered at doorstep. Enjoy your meal!"},
            ],
            "eta_minutes": 0,
            "rider_name": "Karthik M.",
            "sns_opt_in": True,
            "created_at": ts(180),
            "updated_at": ts(132),
        },
        {
            "order_id": "ord-1002",
            "user_id": "usr-customer-1",
            "customer_name": "Aarav Sharma",
            "customer_email": "customer@cravecloud.demo",
            "customer_phone": "+91 98765 43210",
            "restaurant_id": "rest-napoli-hearth",
            "restaurant_name": "Napoli Wood-Fired Hearth",
            "items": [
                {"item_id": "item-nh-2", "name": "Spicy Diavola Pepperoni (11\")", "price": 499.0, "qty": 1, "is_veg": False},
                {"item_id": "item-nh-5", "name": "Garlic Rosemary Dough Balls", "price": 179.0, "qty": 1, "is_veg": True},
            ],
            "subtotal": 678.0,
            "delivery_fee": 40.0,
            "tax": 33.9,
            "discount": 0.0,
            "tip": 30.0,
            "total": 781.9,
            "promo_code": "",
            "payment_method": "Card",
            "delivery_address": "42 Indiranagar 100 Feet Rd, Bengaluru 560038",
            "instructions": "Extra chili flakes please.",
            "status": "Out for Delivery",
            "status_history": [
                {"status": "Placed", "timestamp": ts(28), "note": "Order received by CraveCloud."},
                {"status": "Confirmed", "timestamp": ts(25), "note": "Napoli Wood-Fired Hearth accepted your order."},
                {"status": "Preparing", "timestamp": ts(20), "note": "Baking in our 450°C wood-fired stone oven."},
                {"status": "Out for Delivery", "timestamp": ts(8), "note": "Rider Deepak is 6 mins away."},
            ],
            "eta_minutes": 8,
            "rider_name": "Deepak S.",
            "sns_opt_in": True,
            "created_at": ts(28),
            "updated_at": ts(8),
        },
        {
            "order_id": "ord-1003",
            "user_id": "usr-customer-1",
            "customer_name": "Aarav Sharma",
            "customer_email": "customer@cravecloud.demo",
            "customer_phone": "+91 98765 43210",
            "restaurant_id": "rest-brioche-smash",
            "restaurant_name": "Brioche & Ember Smashburgers",
            "items": [
                {"item_id": "item-bs-1", "name": "Double Cheddar Ember Smash Burger", "price": 299.0, "qty": 1, "is_veg": False},
                {"item_id": "item-bs-4", "name": "Parmesan Truffle Crinkle Fries", "price": 159.0, "qty": 1, "is_veg": True},
            ],
            "subtotal": 458.0,
            "delivery_fee": 0.0,
            "tax": 22.9,
            "discount": 30.0,
            "tip": 0.0,
            "total": 450.9,
            "promo_code": "FREEDEL",
            "payment_method": "COD",
            "delivery_address": "42 Indiranagar 100 Feet Rd, Bengaluru 560038",
            "instructions": "Ring doorbell once.",
            "status": "Preparing",
            "status_history": [
                {"status": "Placed", "timestamp": ts(12), "note": "Order received by CraveCloud."},
                {"status": "Confirmed", "timestamp": ts(10), "note": "Kitchen confirmed order."},
                {"status": "Preparing", "timestamp": ts(6), "note": "Searing patties and crisping truffle fries."},
            ],
            "eta_minutes": 18,
            "rider_name": "Assigning soon",
            "sns_opt_in": True,
            "created_at": ts(12),
            "updated_at": ts(6),
        },
    ]

    reviews = [
        {
            "restaurant_id": "rest-spice-atelier",
            "review_id": "rev-1",
            "user_id": "usr-customer-1",
            "user_name": "Aarav Sharma",
            "rating": 5,
            "comment": "The saffron dum biryani arrived steaming hot and fragrant! Best raita pairing in town.",
            "created_at": ts(120),
        },
        {
            "restaurant_id": "rest-spice-atelier",
            "review_id": "rev-2",
            "user_id": "usr-partner-1",
            "user_name": "Meera K.",
            "rating": 5,
            "comment": "Velvety butter chicken and perfectly blistered garlic naan. Reordering every weekend.",
            "created_at": ts(1440),
        },
        {
            "restaurant_id": "rest-napoli-hearth",
            "review_id": "rev-3",
            "user_id": "usr-customer-1",
            "user_name": "Siddharth R.",
            "rating": 5,
            "comment": "Authentic leopard-spotted sourdough crust and that chili honey drizzle on Diavola is unreal.",
            "created_at": ts(2880),
        },
        {
            "restaurant_id": "rest-kuro-sushi",
            "review_id": "rev-4",
            "user_id": "usr-customer-1",
            "user_name": "Ananya P.",
            "rating": 5,
            "comment": "Chilled packaging kept the salmon nigiri pristine. Feels like fine dining at home.",
            "created_at": ts(3600),
        },
        {
            "restaurant_id": "rest-brioche-smash",
            "review_id": "rev-5",
            "user_id": "usr-customer-1",
            "user_name": "Vikram D.",
            "rating": 4,
            "comment": "Crispy lacy edges and super soft brioche. Truffle fries stay crunchy surprisingly well.",
            "created_at": ts(4200),
        },
        {
            "restaurant_id": "rest-velvet-patisserie",
            "review_id": "rev-6",
            "user_id": "usr-customer-1",
            "user_name": "Neha G.",
            "rating": 5,
            "comment": "Molten chocolate center actually flowed! Insulated dessert box prevented gelato melt.",
            "created_at": ts(5000),
        },
    ]

    notifications = [
        {
            "notification_id": "ntf-seed-1",
            "message_id": "sim-sns-a1b2c3d4",
            "topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:ap-south-1:000000000000:CraveCloud-LocalDemo",
            "event_type": "ORDER_DELIVERED",
            "order_id": "ord-1001",
            "recipient": "customer@cravecloud.demo",
            "subject": "Order ord-1001 Delivered - Enjoy your meal!",
            "message": "Your order ord-1001 from Spice Atelier & Dum House (₹461.30) has been delivered by Karthik M.",
            "attributes": {"event_type": "ORDER_DELIVERED", "order_id": "ord-1001", "severity": "INFO"},
            "delivery_mode": "local",
            "status": "SIMULATED",
            "created_at": ts(132),
        },
        {
            "notification_id": "ntf-seed-2",
            "message_id": "sim-sns-e5f6g7h8",
            "topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:ap-south-1:000000000000:CraveCloud-LocalDemo",
            "event_type": "ORDER_OUT_FOR_DELIVERY",
            "order_id": "ord-1002",
            "recipient": "customer@cravecloud.demo",
            "subject": "Order ord-1002 is Out for Delivery!",
            "message": "Rider Deepak S. has picked up your Napoli Wood-Fired Hearth order (ord-1002). ETA: ~8 mins.",
            "attributes": {"event_type": "ORDER_OUT_FOR_DELIVERY", "order_id": "ord-1002", "severity": "INFO"},
            "delivery_mode": "local",
            "status": "SIMULATED",
            "created_at": ts(8),
        },
        {
            "notification_id": "ntf-seed-3",
            "message_id": "sim-sns-j9k0l1m2",
            "topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:ap-south-1:000000000000:CraveCloud-LocalDemo",
            "event_type": "ORDER_PREPARING",
            "order_id": "ord-1003",
            "recipient": "customer@cravecloud.demo",
            "subject": "Order ord-1003 is Being Prepared",
            "message": "Brioche & Ember Smashburgers started preparing your order (ord-1003). ETA: ~18 mins.",
            "attributes": {"event_type": "ORDER_PREPARING", "order_id": "ord-1003", "severity": "INFO"},
            "delivery_mode": "local",
            "status": "SIMULATED",
            "created_at": ts(6),
        },
    ]

    return {
        "users": users,
        "restaurants": restaurants,
        "menu_items": menu_items,
        "promos": promos,
        "orders": orders,
        "reviews": reviews,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Persistent Local JSON Store (Local Demo Mode)
# ---------------------------------------------------------------------------
class LocalJSONStore:
    mode = "local"
    description = "Persistent Local JSON Store (instance/demo_data.json)"

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        with self._lock:
            if not self.path.exists() or self.path.stat().st_size == 0:
                self._write_locked(build_seed_data())
                logger.info("Seeded local demo database at %s", self.path)
            else:
                try:
                    data = self._read_locked()
                    required = ["users", "restaurants", "menu_items", "promos", "orders", "reviews", "notifications"]
                    if any(k not in data for k in required):
                        seed = build_seed_data()
                        for k in required:
                            data.setdefault(k, seed[k])
                        self._write_locked(data)
                except (json.JSONDecodeError, OSError) as exc:
                    logger.warning("Corrupted local DB (%s); re-seeding.", exc)
                    self._write_locked(build_seed_data())

    def _read_locked(self) -> Dict[str, Any]:
        with open(self.path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write_locked(self, data: Dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix="demo_data_", suffix=".tmp", dir=str(self.path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
                json.dump(data, tmp_file, indent=2, ensure_ascii=False)
            os.replace(tmp_name, self.path)
        finally:
            if os.path.exists(tmp_name):
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass

    # Users
    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._read_locked().get("users", []))

    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return next((u for u in self._read_locked()["users"] if u["user_id"] == user_id), None)

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        email_l = (email or "").lower()
        with self._lock:
            return next((u for u in self._read_locked()["users"] if u["email"].lower() == email_l), None)

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["users"] = [u for u in data["users"] if u["user_id"] != user["user_id"]]
            data["users"].append(user)
            self._write_locked(data)
            return user

    # Restaurants
    def list_restaurants(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._read_locked().get("restaurants", []))

    def get_restaurant(self, restaurant_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return next((r for r in self._read_locked()["restaurants"] if r["restaurant_id"] == restaurant_id), None)

    def put_restaurant(self, restaurant: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["restaurants"] = [r for r in data["restaurants"] if r["restaurant_id"] != restaurant["restaurant_id"]]
            data["restaurants"].append(restaurant)
            self._write_locked(data)
            return restaurant

    def delete_restaurant(self, restaurant_id: str) -> bool:
        with self._lock:
            data = self._read_locked()
            before = len(data["restaurants"])
            data["restaurants"] = [r for r in data["restaurants"] if r["restaurant_id"] != restaurant_id]
            data["menu_items"] = [m for m in data["menu_items"] if m["restaurant_id"] != restaurant_id]
            if len(data["restaurants"]) == before:
                return False
            self._write_locked(data)
            return True

    # Menu Items
    def list_menu_items(self, restaurant_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            items = self._read_locked().get("menu_items", [])
            if restaurant_id:
                return [m for m in items if m["restaurant_id"] == restaurant_id]
            return list(items)

    def get_menu_item(self, restaurant_id: str, item_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return next(
                (m for m in self._read_locked()["menu_items"] if m["restaurant_id"] == restaurant_id and m["item_id"] == item_id),
                None,
            )

    def put_menu_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["menu_items"] = [
                m
                for m in data["menu_items"]
                if not (m["restaurant_id"] == item["restaurant_id"] and m["item_id"] == item["item_id"])
            ]
            data["menu_items"].append(item)
            self._write_locked(data)
            return item

    def delete_menu_item(self, restaurant_id: str, item_id: str) -> bool:
        with self._lock:
            data = self._read_locked()
            before = len(data["menu_items"])
            data["menu_items"] = [
                m
                for m in data["menu_items"]
                if not (m["restaurant_id"] == restaurant_id and m["item_id"] == item_id)
            ]
            if len(data["menu_items"]) == before:
                return False
            self._write_locked(data)
            return True

    # Orders
    def list_orders(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            orders = list(self._read_locked().get("orders", []))
            if user_id:
                orders = [o for o in orders if o.get("user_id") == user_id]
            orders.sort(key=lambda o: o.get("created_at", ""), reverse=True)
            return orders

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return next((o for o in self._read_locked()["orders"] if o["order_id"] == order_id), None)

    def put_order(self, order: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["orders"] = [o for o in data["orders"] if o["order_id"] != order["order_id"]]
            data["orders"].append(order)
            self._write_locked(data)
            return order

    def delete_order(self, order_id: str) -> bool:
        with self._lock:
            data = self._read_locked()
            before = len(data["orders"])
            data["orders"] = [o for o in data["orders"] if o["order_id"] != order_id]
            if len(data["orders"]) == before:
                return False
            self._write_locked(data)
            return True

    # Reviews
    def list_reviews(self, restaurant_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            revs = list(self._read_locked().get("reviews", []))
            if restaurant_id:
                revs = [r for r in revs if r["restaurant_id"] == restaurant_id]
            revs.sort(key=lambda r: r.get("created_at", ""), reverse=True)
            return revs

    def put_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["reviews"] = [
                r
                for r in data["reviews"]
                if not (r["restaurant_id"] == review["restaurant_id"] and r["review_id"] == review["review_id"])
            ]
            data["reviews"].append(review)
            self._write_locked(data)
            return review

    # Notifications
    def list_notifications(self, order_id: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            notes = list(self._read_locked().get("notifications", []))
            if order_id:
                notes = [n for n in notes if n.get("order_id") == order_id]
            notes.sort(key=lambda n: n.get("created_at", ""), reverse=True)
            return notes[:limit]

    def put_notification(self, note: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["notifications"].append(note)
            if len(data["notifications"]) > 500:
                data["notifications"] = data["notifications"][-500:]
            self._write_locked(data)
            return note

    def clear_notifications(self) -> int:
        with self._lock:
            data = self._read_locked()
            count = len(data["notifications"])
            data["notifications"] = []
            self._write_locked(data)
            return count

    # Promos
    def list_promos(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._read_locked().get("promos", []))

    def get_promo(self, code: str) -> Optional[Dict[str, Any]]:
        code_u = (code or "").strip().upper()
        with self._lock:
            return next((p for p in self._read_locked()["promos"] if p["code"].upper() == code_u), None)

    def put_promo(self, promo: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["promos"] = [p for p in data["promos"] if p["code"] != promo["code"]]
            data["promos"].append(promo)
            self._write_locked(data)
            return promo

    def health(self) -> Dict[str, Any]:
        exists = self.path.exists()
        size = self.path.stat().st_size if exists else 0
        return {
            "ok": exists,
            "backend": "local_json",
            "path": str(self.path.relative_to(BASE_DIR)),
            "size_bytes": size,
        }


# ---------------------------------------------------------------------------
# Amazon DynamoDB Store (AWS Cloud Mode via IAM Default Credential Chain)
# ---------------------------------------------------------------------------
class DynamoDBStore:
    mode = "aws"
    description = f"Amazon DynamoDB ({AWS_REGION})"

    def __init__(self, region: str, table_names: Dict[str, str], probe_timeout: bool = False) -> None:
        self.region = region
        self.table_names = table_names
        cfg = BotoConfig(
            region_name=region,
            connect_timeout=2 if probe_timeout else 5,
            read_timeout=3 if probe_timeout else 10,
            retries={"max_attempts": 1 if probe_timeout else 3, "mode": "standard"},
        )
        # Uses default credential provider chain (EC2 IAM instance profile in production).
        self.dynamodb = boto3.resource("dynamodb", region_name=region, config=cfg)
        self.client = self.dynamodb.meta.client
        self.tables = {key: self.dynamodb.Table(name) for key, name in table_names.items()}

    def verify_connectivity(self) -> Tuple[bool, str]:
        try:
            missing = []
            for key, name in self.table_names.items():
                try:
                    self.client.describe_table(TableName=name)
                except ClientError as exc:
                    code = exc.response.get("Error", {}).get("Code", "")
                    if code == "ResourceNotFoundException":
                        missing.append(name)
                    else:
                        return False, f"DynamoDB error on {name}: {code} - {exc.response.get('Error', {}).get('Message', '')}"
            if missing:
                return False, f"Missing DynamoDB tables: {', '.join(missing)}"
            return True, "All DynamoDB tables reachable via IAM."
        except (NoCredentialsError, EndpointConnectionError, BotoCoreError) as exc:
            return False, f"AWS connectivity/IAM unavailable: {exc}"

    def _scan_all(self, table_key: str, **kwargs: Any) -> List[Dict[str, Any]]:
        table = self.tables[table_key]
        items: List[Dict[str, Any]] = []
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
        while "LastEvaluatedKey" in response:
            kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
            response = table.scan(**kwargs)
            items.extend(response.get("Items", []))
        return [from_dynamodb(i) for i in items]

    def seed_if_empty(self) -> None:
        existing = self.tables["restaurants"].scan(Limit=1).get("Items", [])
        if existing:
            return
        seed = build_seed_data()
        for key, table_key in [
            ("users", "users"),
            ("restaurants", "restaurants"),
            ("menu_items", "menu_items"),
            ("promos", "promos"),
            ("orders", "orders"),
            ("reviews", "reviews"),
            ("notifications", "notifications"),
        ]:
            with self.tables[table_key].batch_writer() as batch:
                for record in seed[key]:
                    batch.put_item(Item=to_dynamodb(record))
        logger.info("Seeded empty DynamoDB tables with initial CraveCloud dataset.")

    # Users
    def list_users(self) -> List[Dict[str, Any]]:
        return self._scan_all("users")

    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["users"].get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        email_l = (email or "").lower()
        try:
            resp = self.tables["users"].query(
                IndexName="email-index",
                KeyConditionExpression=boto3.dynamodb.conditions.Key("email").eq(email_l),
                Limit=1,
            )
            items = resp.get("Items", [])
            return from_dynamodb(items[0]) if items else None
        except ClientError:
            items = self._scan_all(
                "users",
                FilterExpression=boto3.dynamodb.conditions.Attr("email").eq(email_l),
            )
            return items[0] if items else None

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        payload = dict(user)
        payload["email"] = payload["email"].lower()
        self.tables["users"].put_item(Item=to_dynamodb(payload))
        return payload

    # Restaurants
    def list_restaurants(self) -> List[Dict[str, Any]]:
        return self._scan_all("restaurants")

    def get_restaurant(self, restaurant_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["restaurants"].get_item(Key={"restaurant_id": restaurant_id})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None

    def put_restaurant(self, restaurant: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["restaurants"].put_item(Item=to_dynamodb(restaurant))
        return restaurant

    def delete_restaurant(self, restaurant_id: str) -> bool:
        existing = self.get_restaurant(restaurant_id)
        if not existing:
            return False
        self.tables["restaurants"].delete_item(Key={"restaurant_id": restaurant_id})
        menu_items = self.list_menu_items(restaurant_id)
        with self.tables["menu_items"].batch_writer() as batch:
            for item in menu_items:
                batch.delete_item(Key={"restaurant_id": restaurant_id, "item_id": item["item_id"]})
        return True

    # Menu Items
    def list_menu_items(self, restaurant_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if restaurant_id:
            resp = self.tables["menu_items"].query(
                KeyConditionExpression=boto3.dynamodb.conditions.Key("restaurant_id").eq(restaurant_id)
            )
            return [from_dynamodb(i) for i in resp.get("Items", [])]
        return self._scan_all("menu_items")

    def get_menu_item(self, restaurant_id: str, item_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["menu_items"].get_item(Key={"restaurant_id": restaurant_id, "item_id": item_id})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None

    def put_menu_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["menu_items"].put_item(Item=to_dynamodb(item))
        return item

    def delete_menu_item(self, restaurant_id: str, item_id: str) -> bool:
        if not self.get_menu_item(restaurant_id, item_id):
            return False
        self.tables["menu_items"].delete_item(Key={"restaurant_id": restaurant_id, "item_id": item_id})
        return True

    # Orders
    def list_orders(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if user_id:
            try:
                resp = self.tables["orders"].query(
                    IndexName="user_id-created_at-index",
                    KeyConditionExpression=boto3.dynamodb.conditions.Key("user_id").eq(user_id),
                    ScanIndexForward=False,
                )
                return [from_dynamodb(i) for i in resp.get("Items", [])]
            except ClientError:
                orders = self._scan_all(
                    "orders",
                    FilterExpression=boto3.dynamodb.conditions.Attr("user_id").eq(user_id),
                )
        else:
            orders = self._scan_all("orders")
        orders.sort(key=lambda o: o.get("created_at", ""), reverse=True)
        return orders

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["orders"].get_item(Key={"order_id": order_id})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None

    def put_order(self, order: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["orders"].put_item(Item=to_dynamodb(order))
        return order

    def delete_order(self, order_id: str) -> bool:
        if not self.get_order(order_id):
            return False
        self.tables["orders"].delete_item(Key={"order_id": order_id})
        return True

    # Reviews
    def list_reviews(self, restaurant_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if restaurant_id:
            resp = self.tables["reviews"].query(
                KeyConditionExpression=boto3.dynamodb.conditions.Key("restaurant_id").eq(restaurant_id)
            )
            revs = [from_dynamodb(i) for i in resp.get("Items", [])]
        else:
            revs = self._scan_all("reviews")
        revs.sort(key=lambda r: r.get("created_at", ""), reverse=True)
        return revs

    def put_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["reviews"].put_item(Item=to_dynamodb(review))
        return review

    # Notifications
    def list_notifications(self, order_id: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        if order_id:
            try:
                resp = self.tables["notifications"].query(
                    IndexName="order_id-created_at-index",
                    KeyConditionExpression=boto3.dynamodb.conditions.Key("order_id").eq(order_id),
                    ScanIndexForward=False,
                    Limit=limit,
                )
                return [from_dynamodb(i) for i in resp.get("Items", [])]
            except ClientError:
                notes = self._scan_all(
                    "notifications",
                    FilterExpression=boto3.dynamodb.conditions.Attr("order_id").eq(order_id),
                )
        else:
            notes = self._scan_all("notifications")
        notes.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return notes[:limit]

    def put_notification(self, note: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["notifications"].put_item(Item=to_dynamodb(note))
        return note

    def clear_notifications(self) -> int:
        notes = self._scan_all("notifications")
        with self.tables["notifications"].batch_writer() as batch:
            for n in notes:
                batch.delete_item(Key={"notification_id": n["notification_id"]})
        return len(notes)

    # Promos
    def list_promos(self) -> List[Dict[str, Any]]:
        return self._scan_all("promos")

    def get_promo(self, code: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["promos"].get_item(Key={"code": (code or "").strip().upper()})
        item = resp.get("Item")
        return from_dynamodb(item) if item else None

    def put_promo(self, promo: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["promos"].put_item(Item=to_dynamodb(promo))
        return promo

    def health(self) -> Dict[str, Any]:
        ok, msg = self.verify_connectivity()
        return {
            "ok": ok,
            "backend": "dynamodb",
            "region": self.region,
            "tables": self.table_names,
            "message": msg,
        }


# ---------------------------------------------------------------------------
# Amazon SNS Notifier (Real AWS SNS Publish or Local Simulation)
# ---------------------------------------------------------------------------
class SNSNotifier:
    def __init__(self, store: Any, mode: str, region: str, topic_arn: str) -> None:
        self.store = store
        self.mode = mode  # "aws" or "local"
        self.region = region
        self.topic_arn = topic_arn or f"arn:aws:sns:{region}:000000000000:CraveCloud-LocalDemo"
        self._client = None
        if self.mode == "aws" and topic_arn:
            cfg = BotoConfig(region_name=region, connect_timeout=4, read_timeout=6, retries={"max_attempts": 2})
            self._client = boto3.client("sns", region_name=region, config=cfg)

    def publish(
        self,
        event_type: str,
        subject: str,
        message: str,
        order_id: str = "SYSTEM",
        recipient: str = "all-subscribers",
        severity: str = "INFO",
    ) -> Dict[str, Any]:
        now_iso = utc_now_iso()
        attrs = {
            "event_type": event_type,
            "order_id": order_id or "SYSTEM",
            "severity": severity,
        }
        status = "SIMULATED"
        delivery_mode = "local"
        message_id = f"sim-sns-{uuid.uuid4().hex[:12]}"
        error_detail = ""

        if self.mode == "aws" and self._client and self.topic_arn and "000000000000" not in self.topic_arn:
            try:
                response = self._client.publish(
                    TopicArn=self.topic_arn,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "order_id": {"DataType": "String", "StringValue": order_id or "SYSTEM"},
                        "severity": {"DataType": "String", "StringValue": severity},
                    },
                )
                message_id = response.get("MessageId", message_id)
                status = "SENT"
                delivery_mode = "aws_sns"
                logger.info("Published SNS notification %s (%s) for %s", message_id, event_type, order_id)
            except (ClientError, NoCredentialsError, EndpointConnectionError, BotoCoreError) as exc:
                status = "FAILED"
                delivery_mode = "aws_sns"
                error_detail = str(exc)
                logger.error("SNS publish failed for %s: %s", event_type, exc)
        else:
            logger.info("[LOCAL SNS SIMULATOR] %s | %s | %s", event_type, subject, message)

        record = {
            "notification_id": gen_id("ntf"),
            "message_id": message_id,
            "topic_arn": self.topic_arn,
            "event_type": event_type,
            "order_id": order_id or "SYSTEM",
            "recipient": recipient,
            "subject": subject[:120],
            "message": message,
            "attributes": attrs,
            "delivery_mode": delivery_mode,
            "status": status,
            "error_detail": error_detail,
            "created_at": now_iso,
        }
        try:
            self.store.put_notification(record)
        except Exception as exc:
            logger.warning("Could not persist notification record: %s", exc)
        return record


# ---------------------------------------------------------------------------
# Backend Initialization (Explicit AWS vs Local Demo Mode Separation)
# ---------------------------------------------------------------------------
INIT_STATUS: Dict[str, Any] = {
    "requested_mode": APP_MODE,
    "active_mode": "local",
    "reason": "",
    "aws_region": AWS_REGION,
    "sns_topic_configured": bool(SNS_TOPIC_ARN and "123456789012" not in SNS_TOPIC_ARN),
    "started_at": utc_now_iso(),
}


def init_services() -> Tuple[Any, SNSNotifier]:
    if APP_MODE == "local":
        store = LocalJSONStore(LOCAL_DB_PATH)
        INIT_STATUS["active_mode"] = "local"
        INIT_STATUS["reason"] = "Explicitly configured for Local Demo Mode (APP_MODE=local)."
        notifier = SNSNotifier(store, mode="local", region=AWS_REGION, topic_arn=SNS_TOPIC_ARN)
        return store, notifier

    if APP_MODE == "aws":
        ddb = DynamoDBStore(AWS_REGION, TABLE_NAMES, probe_timeout=False)
        ok, msg = ddb.verify_connectivity()
        if ok:
            try:
                ddb.seed_if_empty()
            except Exception as exc:
                logger.warning("DynamoDB seed skipped: %s", exc)
            INIT_STATUS["active_mode"] = "aws"
            INIT_STATUS["reason"] = msg
            notifier = SNSNotifier(ddb, mode="aws", region=AWS_REGION, topic_arn=SNS_TOPIC_ARN)
            return ddb, notifier
        logger.error("APP_MODE=aws requested, but DynamoDB check failed: %s", msg)
        INIT_STATUS["active_mode"] = "aws_degraded"
        INIT_STATUS["reason"] = msg
        notifier = SNSNotifier(ddb, mode="aws", region=AWS_REGION, topic_arn=SNS_TOPIC_ARN)
        return ddb, notifier

    # AUTO mode: quick probe only if IAM credentials or EC2 metadata hint exists
    try:
        # Use short timeouts so local startup stays instantaneous without credentials
        session_check = boto3.Session(region_name=AWS_REGION)
        creds = session_check.get_credentials()
        if creds is not None:
            ddb = DynamoDBStore(AWS_REGION, TABLE_NAMES, probe_timeout=True)
            ok, msg = ddb.verify_connectivity()
            if ok:
                try:
                    ddb.seed_if_empty()
                except Exception as exc:
                    logger.warning("DynamoDB seed skipped: %s", exc)
                INIT_STATUS["active_mode"] = "aws"
                INIT_STATUS["reason"] = "Connected to Amazon DynamoDB via IAM default credential chain."
                notifier = SNSNotifier(ddb, mode="aws", region=AWS_REGION, topic_arn=SNS_TOPIC_ARN)
                return ddb, notifier
            reason = f"AWS credentials detected, fallback to Local Demo Mode ({msg})."
        else:
            reason = "No IAM role/AWS credentials detected. Running in Local Demo Mode with persistent JSON storage."
    except Exception as exc:
        reason = f"AWS unavailable ({exc}). Running in Local Demo Mode."

    store = LocalJSONStore(LOCAL_DB_PATH)
    INIT_STATUS["active_mode"] = "local"
    INIT_STATUS["reason"] = reason
    logger.info(reason)
    notifier = SNSNotifier(store, mode="local", region=AWS_REGION, topic_arn=SNS_TOPIC_ARN)
    return store, notifier


DATA_STORE, NOTIFIER = init_services()


# ---------------------------------------------------------------------------
# Auth & Session Helpers
# ---------------------------------------------------------------------------
def get_current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        return DATA_STORE.get_user_by_id(uid)
    except Exception as exc:
        logger.warning("Failed to fetch current user: %s", exc)
        return None


def is_staff(user: Optional[Dict[str, Any]]) -> bool:
    return bool(user and user.get("role") in {"admin", "partner"})


def require_auth(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            return jsonify({"error": "Please sign in to continue."}), 401
        return fn(user, *args, **kwargs)

    return wrapper


def require_staff(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            return jsonify({"error": "Authentication required."}), 401
        if not is_staff(user):
            return jsonify({"error": "Admin or Restaurant Partner privileges required."}), 403
        return fn(user, *args, **kwargs)

    return wrapper


# ---------------------------------------------------------------------------
# Cart Helpers (Server-side Session Cart, Validated Against Active Store)
# ---------------------------------------------------------------------------
def get_raw_cart() -> Dict[str, Any]:
    cart = session.get("cart")
    if not isinstance(cart, dict):
        cart = {"restaurant_id": None, "items": {}, "promo_code": ""}
        session["cart"] = cart
    cart.setdefault("items", {})
    cart.setdefault("promo_code", "")
    return cart


def compute_cart_summary() -> Dict[str, Any]:
    cart = get_raw_cart()
    rid = cart.get("restaurant_id")
    raw_items: Dict[str, int] = cart.get("items", {})
    promo_code = (cart.get("promo_code") or "").upper()

    if not rid or not raw_items:
        return {
            "restaurant_id": None,
            "restaurant": None,
            "items": [],
            "item_count": 0,
            "subtotal": 0.0,
            "delivery_fee": 0.0,
            "tax": 0.0,
            "discount": 0.0,
            "promo_code": "",
            "promo_message": "",
            "total": 0.0,
        }

    restaurant = DATA_STORE.get_restaurant(rid)
    if not restaurant:
        session["cart"] = {"restaurant_id": None, "items": {}, "promo_code": ""}
        return compute_cart_summary()

    detailed_items = []
    subtotal = 0.0
    item_count = 0
    for item_id, qty in list(raw_items.items()):
        menu_item = DATA_STORE.get_menu_item(rid, item_id)
        if not menu_item or not menu_item.get("available", True) or qty <= 0:
            raw_items.pop(item_id, None)
            continue
        price = float(menu_item["price"])
        line_total = round(price * qty, 2)
        subtotal += line_total
        item_count += qty
        detailed_items.append(
            {
                "item_id": menu_item["item_id"],
                "restaurant_id": rid,
                "name": menu_item["name"],
                "price": price,
                "qty": qty,
                "line_total": line_total,
                "is_veg": bool(menu_item.get("is_veg", False)),
                "category": menu_item.get("category", ""),
                "image_url": menu_item.get("image_url", ""),
            }
        )

    if not detailed_items:
        session["cart"] = {"restaurant_id": None, "items": {}, "promo_code": ""}
        return compute_cart_summary()

    subtotal = round(subtotal, 2)
    delivery_fee = round(float(restaurant.get("delivery_fee", 35.0)), 2)
    tax = round(subtotal * TAX_RATE, 2)
    discount = 0.0
    promo_message = ""
    applied_code = ""

    if promo_code:
        promo = DATA_STORE.get_promo(promo_code)
        if promo and promo.get("active", True):
            min_ord = float(promo.get("min_order", 0))
            if subtotal >= min_ord:
                applied_code = promo["code"]
                ptype = promo.get("discount_type")
                if ptype == "percent":
                    discount = min(round(subtotal * (float(promo["discount_value"]) / 100.0), 2), float(promo.get("max_discount", 9999)))
                    promo_message = f"{promo['code']} applied! You saved ₹{discount:.2f}."
                elif ptype == "flat":
                    discount = min(float(promo["discount_value"]), subtotal)
                    promo_message = f"{promo['code']} applied! Flat ₹{discount:.2f} off."
                elif ptype == "free_delivery":
                    discount = delivery_fee
                    delivery_fee = 0.0
                    promo_message = f"{promo['code']} applied! Free delivery unlocked."
            else:
                promo_message = f"Add ₹{min_ord - subtotal:.0f} more to use {promo['code']}."
        else:
            promo_message = "Invalid or expired promo code."

    # Keep free_delivery from double-subtracting from total
    applied_promo = DATA_STORE.get_promo(applied_code) if applied_code else None
    effective_discount = 0.0 if (applied_promo and applied_promo.get("discount_type") == "free_delivery") else discount
    total = round(max(0.0, subtotal + delivery_fee + tax - effective_discount), 2)

    return {
        "restaurant_id": rid,
        "restaurant": restaurant,
        "items": detailed_items,
        "item_count": item_count,
        "subtotal": subtotal,
        "delivery_fee": delivery_fee,
        "tax": tax,
        "discount": round(discount, 2),
        "effective_discount": round(effective_discount, 2),
        "promo_code": applied_code,
        "promo_message": promo_message,
        "total": total,
    }


def recalculate_restaurant_rating(restaurant_id: str) -> None:
    restaurant = DATA_STORE.get_restaurant(restaurant_id)
    if not restaurant:
        return
    reviews = DATA_STORE.list_reviews(restaurant_id)
    if reviews:
        avg = round(sum(float(r.get("rating", 5)) for r in reviews) / len(reviews), 1)
        restaurant["rating"] = avg
        restaurant["review_count"] = len(reviews)
        DATA_STORE.put_restaurant(restaurant)


# ---------------------------------------------------------------------------
# Template Context & Filters
# ---------------------------------------------------------------------------
@app.template_filter("currency")
def currency_filter(value: Any) -> str:
    try:
        return f"₹{float(value):,.2f}" if float(value) % 1 else f"₹{int(float(value)):,}"
    except (TypeError, ValueError):
        return "₹0"


@app.template_filter("status_slug")
def status_slug_filter(value: str) -> str:
    return slug_status(value)


@app.template_filter("short_time")
def short_time_filter(iso_str: str) -> str:
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        local_dt = dt.astimezone(timezone(timedelta(hours=5, minutes=30)))
        return local_dt.strftime("%d %b, %I:%M %p")
    except ValueError:
        return iso_str


@app.context_processor
def inject_globals() -> Dict[str, Any]:
    user = get_current_user()
    cart_summary = compute_cart_summary()
    return {
        "current_user": public_user(user),
        "is_staff": is_staff(user),
        "cart_count": cart_summary["item_count"],
        "active_mode": INIT_STATUS["active_mode"],
        "aws_region": AWS_REGION,
        "cuisines": CUISINES,
        "app_name": "CraveCloud",
    }


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Resource not found."}), 404
    return render_template("index.html", error_banner="The page you were looking for could not be found.", **_home_context()), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error. Please try again."}), 500
    return render_template("index.html", error_banner="Something went wrong. Please refresh and try again.", **_home_context()), 500


@app.errorhandler(ClientError)
def handle_aws_client_error(err):
    code = err.response.get("Error", {}).get("Code", "AWSClientError")
    msg = err.response.get("Error", {}).get("Message", "AWS service error.")
    logger.error("AWS ClientError [%s]: %s", code, msg)
    if code in {"AccessDenied", "AccessDeniedException", "UnauthorizedOperation"}:
        return jsonify({"error": f"AWS IAM permission error ({code}): verify EC2 instance profile policy."}), 403
    return jsonify({"error": f"AWS service error ({code}): {msg}"}), 503


# ---------------------------------------------------------------------------
# Page Routes (HTML Views)
# ---------------------------------------------------------------------------
def _home_context() -> Dict[str, Any]:
    restaurants = DATA_STORE.list_restaurants()
    restaurants.sort(key=lambda r: (not r.get("is_featured", False), -float(r.get("rating", 0))))
    featured_restaurants = restaurants[:6]
    all_items = DATA_STORE.list_menu_items()
    rest_map = {r["restaurant_id"]: r for r in restaurants}
    trending_dishes = []
    for item in all_items:
        if item.get("is_bestseller") and item.get("available", True) and item.get("restaurant_id") in rest_map:
            enriched = dict(item)
            enriched["restaurant_name"] = rest_map[item["restaurant_id"]]["name"]
            enriched["restaurant_image"] = rest_map[item["restaurant_id"]]["image_url"]
            enriched["delivery_time_min"] = rest_map[item["restaurant_id"]]["delivery_time_min"]
            trending_dishes.append(enriched)
    promos = [p for p in DATA_STORE.list_promos() if p.get("active", True)]
    return {
        "featured_restaurants": featured_restaurants,
        "trending_dishes": trending_dishes[:8],
        "promos": promos,
        "stats": {
            "restaurants": len(restaurants),
            "dishes": len(all_items),
            "orders": len(DATA_STORE.list_orders()),
            "notifications": len(DATA_STORE.list_notifications()),
        },
    }


@app.route("/")
def index():
    return render_template("index.html", **_home_context())


@app.route("/restaurants")
def restaurants_page():
    q = sanitize_str(request.args.get("q", ""), 100)
    cuisine = sanitize_str(request.args.get("cuisine", ""), 50)
    veg = request.args.get("veg", "") == "1"
    sort_by = request.args.get("sort", "rating")
    restaurants = filter_restaurants(q=q, cuisine=cuisine, veg_only=veg, sort_by=sort_by)
    return render_template(
        "restaurants.html",
        restaurants=restaurants,
        q=q,
        selected_cuisine=cuisine,
        veg_only=veg,
        sort_by=sort_by,
    )


@app.route("/restaurants/<restaurant_id>")
def restaurant_detail_page(restaurant_id: str):
    restaurant = DATA_STORE.get_restaurant(restaurant_id)
    if not restaurant:
        abort(404)
    menu_items = DATA_STORE.list_menu_items(restaurant_id)
    categories: List[str] = []
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for item in menu_items:
        cat = item.get("category", "Signature Dishes")
        if cat not in grouped:
            categories.append(cat)
            grouped[cat] = []
        grouped[cat].append(item)
    reviews = DATA_STORE.list_reviews(restaurant_id)
    cart_summary = compute_cart_summary()
    cart_qty = {}
    if cart_summary["restaurant_id"] == restaurant_id:
        cart_qty = {i["item_id"]: i["qty"] for i in cart_summary["items"]}
    return render_template(
        "restaurant_detail.html",
        restaurant=restaurant,
        categories=categories,
        grouped_menu=grouped,
        menu_items=menu_items,
        reviews=reviews,
        cart_qty=cart_qty,
        cart_summary=cart_summary,
    )


@app.route("/cart")
def cart_page():
    cart_summary = compute_cart_summary()
    promos = [p for p in DATA_STORE.list_promos() if p.get("active", True)]
    return render_template("cart.html", cart=cart_summary, promos=promos)


@app.route("/orders")
def orders_page():
    user = get_current_user()
    if user:
        orders = DATA_STORE.list_orders() if is_staff(user) else DATA_STORE.list_orders(user_id=user["user_id"])
    else:
        orders = []
    return render_template("orders.html", orders=orders, statuses=ORDER_STATUSES)


@app.route("/orders/<order_id>")
def order_detail_page(order_id: str):
    order = DATA_STORE.get_order(order_id)
    if not order:
        abort(404)
    user = get_current_user()
    # Allow owners, staff, or guests who placed this order in the current session
    guest_orders = session.get("guest_orders", [])
    if not is_staff(user) and (not user or order.get("user_id") != user["user_id"]) and order_id not in guest_orders:
        return redirect(url_for("auth_page", next=request.path))
    notifications = DATA_STORE.list_notifications(order_id=order_id, limit=50)
    restaurant = DATA_STORE.get_restaurant(order["restaurant_id"])
    return render_template(
        "order_detail.html",
        order=order,
        restaurant=restaurant,
        notifications=notifications,
        order_flow=ACTIVE_ORDER_FLOW,
        valid_next=VALID_STATUS_TRANSITIONS.get(order["status"], []),
    )


@app.route("/notifications")
def notifications_page():
    user = get_current_user()
    notes = DATA_STORE.list_notifications(limit=100)
    if user and not is_staff(user):
        user_order_ids = {o["order_id"] for o in DATA_STORE.list_orders(user_id=user["user_id"])}
        notes = [
            n
            for n in notes
            if n.get("order_id") in user_order_ids or n.get("recipient") == user.get("email")
        ]
    elif not user:
        guest_orders = set(session.get("guest_orders", []))
        notes = [n for n in notes if n.get("order_id") in guest_orders]
    return render_template("notifications.html", notifications=notes, init_status=INIT_STATUS)


@app.route("/admin")
def admin_page():
    user = get_current_user()
    restaurants = DATA_STORE.list_restaurants()
    orders = DATA_STORE.list_orders()
    menu_items = DATA_STORE.list_menu_items()
    notifications = DATA_STORE.list_notifications(limit=80)
    stats = compute_admin_stats(restaurants, orders, menu_items, notifications)
    return render_template(
        "admin.html",
        stats=stats,
        restaurants=restaurants,
        orders=orders,
        menu_items=menu_items,
        notifications=notifications,
        statuses=ORDER_STATUSES,
        valid_transitions=VALID_STATUS_TRANSITIONS,
        system_info=get_system_status_dict(),
        authorized=is_staff(user),
    )


@app.route("/auth")
def auth_page():
    return render_template("auth.html", next_url=sanitize_str(request.args.get("next", "/"), 200))


# ---------------------------------------------------------------------------
# Internal Business Logic Helpers
# ---------------------------------------------------------------------------
def filter_restaurants(
    q: str = "",
    cuisine: str = "",
    veg_only: bool = False,
    sort_by: str = "rating",
    min_rating: float = 0.0,
) -> List[Dict[str, Any]]:
    restaurants = DATA_STORE.list_restaurants()
    q_l = q.strip().lower()
    c_l = cuisine.strip().lower()
    if q_l:
        all_items = DATA_STORE.list_menu_items()
        matching_rids = {
            m["restaurant_id"]
            for m in all_items
            if q_l in m.get("name", "").lower() or q_l in m.get("description", "").lower() or q_l in m.get("category", "").lower()
        }
        restaurants = [
            r
            for r in restaurants
            if q_l in r.get("name", "").lower()
            or q_l in r.get("cuisine", "").lower()
            or q_l in r.get("tagline", "").lower()
            or q_l in r.get("area", "").lower()
            or r["restaurant_id"] in matching_rids
        ]
    if c_l and c_l != "all":
        restaurants = [r for r in restaurants if r.get("cuisine", "").lower() == c_l]
    if veg_only:
        restaurants = [r for r in restaurants if r.get("is_pure_veg", False)]
    if min_rating > 0:
        restaurants = [r for r in restaurants if float(r.get("rating", 0)) >= min_rating]

    if sort_by == "delivery_time":
        restaurants.sort(key=lambda r: int(r.get("delivery_time_min", 30)))
    elif sort_by == "price_low":
        restaurants.sort(key=lambda r: float(r.get("price_for_two", 500)))
    elif sort_by == "delivery_fee":
        restaurants.sort(key=lambda r: float(r.get("delivery_fee", 40)))
    else:
        restaurants.sort(key=lambda r: (-float(r.get("rating", 0)), -int(r.get("review_count", 0))))
    return restaurants


def compute_admin_stats(
    restaurants: List[Dict[str, Any]],
    orders: List[Dict[str, Any]],
    menu_items: List[Dict[str, Any]],
    notifications: List[Dict[str, Any]],
) -> Dict[str, Any]:
    non_cancelled = [o for o in orders if o.get("status") != "Cancelled"]
    revenue = round(sum(float(o.get("total", 0)) for o in non_cancelled), 2)
    active_orders = sum(1 for o in orders if o.get("status") in {"Placed", "Confirmed", "Preparing", "Out for Delivery"})
    delivered_orders = sum(1 for o in orders if o.get("status") == "Delivered")
    cancelled_orders = sum(1 for o in orders if o.get("status") == "Cancelled")
    avg_order_value = round(revenue / len(non_cancelled), 2) if non_cancelled else 0.0
    status_counts = {s: sum(1 for o in orders if o.get("status") == s) for s in ORDER_STATUSES}
    return {
        "total_revenue": revenue,
        "total_orders": len(orders),
        "active_orders": active_orders,
        "delivered_orders": delivered_orders,
        "cancelled_orders": cancelled_orders,
        "avg_order_value": avg_order_value,
        "total_restaurants": len(restaurants),
        "open_restaurants": sum(1 for r in restaurants if r.get("is_open", True)),
        "total_menu_items": len(menu_items),
        "total_users": len(DATA_STORE.list_users()),
        "total_notifications": len(notifications),
        "status_counts": status_counts,
    }


def get_system_status_dict() -> Dict[str, Any]:
    return {
        "app_name": "CraveCloud",
        "mode": INIT_STATUS["active_mode"],
        "requested_mode": INIT_STATUS["requested_mode"],
        "reason": INIT_STATUS["reason"],
        "storage_backend": DATA_STORE.description,
        "storage_health": DATA_STORE.health(),
        "sns": {
            "mode": "aws_sns" if INIT_STATUS["active_mode"] == "aws" and INIT_STATUS["sns_topic_configured"] else "local_simulator",
            "topic_arn": SNS_TOPIC_ARN or f"arn:aws:sns:{AWS_REGION}:000000000000:CraveCloud-LocalDemo",
            "region": AWS_REGION,
        },
        "iam": {
            "credential_source": "EC2 IAM Instance Profile / Default Provider Chain",
            "hardcoded_keys": False,
        },
        "tables": TABLE_NAMES,
        "started_at": INIT_STATUS["started_at"],
    }


# ---------------------------------------------------------------------------
# REST API - System & Health
# ---------------------------------------------------------------------------
@app.route("/api/health", methods=["GET"])
def api_health():
    health = DATA_STORE.health()
    return jsonify(
        {
            "status": "healthy" if health.get("ok") else "degraded",
            "mode": INIT_STATUS["active_mode"],
            "storage": health,
            "sns_mode": "aws_sns" if INIT_STATUS["active_mode"] == "aws" and INIT_STATUS["sns_topic_configured"] else "local_simulator",
            "timestamp": utc_now_iso(),
        }
    ), (200 if health.get("ok") else 503)


@app.route("/api/system/status", methods=["GET"])
def api_system_status():
    return jsonify(get_system_status_dict())


@app.route("/api/promos", methods=["GET"])
def api_promos():
    promos = [p for p in DATA_STORE.list_promos() if p.get("active", True)]
    return jsonify({"promos": promos})


# ---------------------------------------------------------------------------
# REST API - Authentication
# ---------------------------------------------------------------------------
@app.route("/api/auth/register", methods=["POST"])
def api_register():
    data = request.get_json(silent=True) or {}
    name = sanitize_str(data.get("name"), 80)
    email = sanitize_str(data.get("email"), 120).lower()
    phone = sanitize_str(data.get("phone"), 25)
    address = sanitize_str(data.get("address"), 240)
    password = str(data.get("password") or "")

    if len(name) < 2:
        return jsonify({"error": "Please enter your full name (at least 2 characters)."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if phone and not is_valid_phone(phone):
        return jsonify({"error": "Please enter a valid phone number."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400
    if DATA_STORE.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": gen_id("usr"),
        "name": name,
        "email": email,
        "phone": phone,
        "role": "customer",
        "address": address,
        "password_hash": generate_password_hash(password),
        "sms_opt_in": bool(data.get("sms_opt_in", True)),
        "created_at": utc_now_iso(),
    }
    DATA_STORE.put_user(user)
    session.permanent = True
    session["user_id"] = user["user_id"]

    NOTIFIER.publish(
        event_type="USER_REGISTERED",
        subject="Welcome to CraveCloud!",
        message=f"Hi {name}, your CraveCloud account is active. Use code FIRST50 for flat ₹100 off your first order!",
        order_id="ACCOUNT",
        recipient=email,
    )
    return jsonify({"user": public_user(user), "message": "Account created successfully!"}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    data = request.get_json(silent=True) or {}
    email = sanitize_str(data.get("email"), 120).lower()
    password = str(data.get("password") or "")
    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = DATA_STORE.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session.permanent = True
    session["user_id"] = user["user_id"]
    return jsonify({"user": public_user(user), "message": f"Welcome back, {user['name']}!"})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.pop("user_id", None)
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = get_current_user()
    return jsonify({"user": public_user(user)})


@app.route("/api/auth/profile", methods=["PUT"])
@require_auth
def api_update_profile(user):
    data = request.get_json(silent=True) or {}
    if "name" in data:
        name = sanitize_str(data.get("name"), 80)
        if len(name) < 2:
            return jsonify({"error": "Name must be at least 2 characters."}), 400
        user["name"] = name
    if "phone" in data:
        phone = sanitize_str(data.get("phone"), 25)
        if phone and not is_valid_phone(phone):
            return jsonify({"error": "Invalid phone number."}), 400
        user["phone"] = phone
    if "address" in data:
        user["address"] = sanitize_str(data.get("address"), 240)
    if "sms_opt_in" in data:
        user["sms_opt_in"] = bool(data.get("sms_opt_in"))
    DATA_STORE.put_user(user)
    return jsonify({"user": public_user(user), "message": "Profile updated."})


# ---------------------------------------------------------------------------
# REST API - Restaurants CRUD
# ---------------------------------------------------------------------------
@app.route("/api/restaurants", methods=["GET"])
def api_list_restaurants():
    restaurants = filter_restaurants(
        q=sanitize_str(request.args.get("q", ""), 100),
        cuisine=sanitize_str(request.args.get("cuisine", ""), 50),
        veg_only=request.args.get("veg", "") == "1",
        sort_by=request.args.get("sort", "rating"),
        min_rating=safe_float(request.args.get("min_rating"), 0.0, 0.0, 5.0),
    )
    return jsonify({"restaurants": restaurants, "count": len(restaurants)})


@app.route("/api/restaurants/<restaurant_id>", methods=["GET"])
def api_get_restaurant(restaurant_id: str):
    restaurant = DATA_STORE.get_restaurant(restaurant_id)
    if not restaurant:
        return jsonify({"error": "Restaurant not found."}), 404
    menu = DATA_STORE.list_menu_items(restaurant_id)
    reviews = DATA_STORE.list_reviews(restaurant_id)
    return jsonify({"restaurant": restaurant, "menu_items": menu, "reviews": reviews})


@app.route("/api/restaurants", methods=["POST"])
@require_staff
def api_create_restaurant(user):
    data = request.get_json(silent=True) or {}
    name = sanitize_str(data.get("name"), 100)
    cuisine = sanitize_str(data.get("cuisine"), 50)
    if len(name) < 2 or not cuisine:
        return jsonify({"error": "Restaurant name and cuisine are required."}), 400

    restaurant = {
        "restaurant_id": gen_id("rest"),
        "name": name,
        "cuisine": cuisine,
        "tagline": sanitize_str(data.get("tagline"), 160) or f"Freshly crafted {cuisine} favorites",
        "description": sanitize_str(data.get("description"), 500),
        "rating": safe_float(data.get("rating"), 4.5, 1.0, 5.0),
        "review_count": safe_int(data.get("review_count"), 1, 0),
        "delivery_time_min": safe_int(data.get("delivery_time_min"), 30, 10, 120),
        "delivery_fee": safe_float(data.get("delivery_fee"), 35.0, 0.0, 200.0),
        "min_order": safe_float(data.get("min_order"), 199.0, 0.0, 2000.0),
        "price_for_two": safe_int(data.get("price_for_two"), 600, 100, 10000),
        "area": sanitize_str(data.get("area"), 80) or "Central",
        "address": sanitize_str(data.get("address"), 240) or "Bengaluru",
        "image_url": sanitize_str(data.get("image_url"), 300) or "/static/images/hero-feast.svg",
        "is_open": bool(data.get("is_open", True)),
        "is_pure_veg": bool(data.get("is_pure_veg", False)),
        "is_featured": bool(data.get("is_featured", False)),
        "owner_id": user["user_id"],
        "tags": [sanitize_str(t, 30) for t in (data.get("tags") or [cuisine, "New"])][:6],
        "created_at": utc_now_iso(),
    }
    DATA_STORE.put_restaurant(restaurant)
    return jsonify({"restaurant": restaurant, "message": "Restaurant created."}), 201


@app.route("/api/restaurants/<restaurant_id>", methods=["PUT"])
@require_staff
def api_update_restaurant(user, restaurant_id: str):
    restaurant = DATA_STORE.get_restaurant(restaurant_id)
    if not restaurant:
        return jsonify({"error": "Restaurant not found."}), 404
    data = request.get_json(silent=True) or {}
    for field, max_len in [("name", 100), ("cuisine", 50), ("tagline", 160), ("description", 500), ("area", 80), ("address", 240), ("image_url", 300)]:
        if field in data:
            val = sanitize_str(data[field], max_len)
            if field in {"name", "cuisine"} and not val:
                return jsonify({"error": f"{field.title()} cannot be empty."}), 400
            restaurant[field] = val
    if "delivery_time_min" in data:
        restaurant["delivery_time_min"] = safe_int(data["delivery_time_min"], 30, 10, 120)
    if "delivery_fee" in data:
        restaurant["delivery_fee"] = safe_float(data["delivery_fee"], 35.0, 0.0, 200.0)
    if "min_order" in data:
        restaurant["min_order"] = safe_float(data["min_order"], 199.0, 0.0, 2000.0)
    if "price_for_two" in data:
        restaurant["price_for_two"] = safe_int(data["price_for_two"], 600, 100, 10000)
    for bfield in ["is_open", "is_pure_veg", "is_featured"]:
        if bfield in data:
            restaurant[bfield] = bool(data[bfield])
    if "tags" in data and isinstance(data["tags"], list):
        restaurant["tags"] = [sanitize_str(t, 30) for t in data["tags"] if sanitize_str(t, 30)][:6]
    DATA_STORE.put_restaurant(restaurant)
    return jsonify({"restaurant": restaurant, "message": "Restaurant updated."})


@app.route("/api/restaurants/<restaurant_id>", methods=["DELETE"])
@require_staff
def api_delete_restaurant(user, restaurant_id: str):
    if not DATA_STORE.delete_restaurant(restaurant_id):
        return jsonify({"error": "Restaurant not found."}), 404
    return jsonify({"message": "Restaurant and its menu items deleted."})


# ---------------------------------------------------------------------------
# REST API - Menu Items CRUD
# ---------------------------------------------------------------------------
@app.route("/api/restaurants/<restaurant_id>/menu", methods=["GET"])
def api_list_menu(restaurant_id: str):
    if not DATA_STORE.get_restaurant(restaurant_id):
        return jsonify({"error": "Restaurant not found."}), 404
    items = DATA_STORE.list_menu_items(restaurant_id)
    if request.args.get("veg") == "1":
        items = [m for m in items if m.get("is_veg", False)]
    category = sanitize_str(request.args.get("category", ""), 60).lower()
    if category:
        items = [m for m in items if m.get("category", "").lower() == category]
    return jsonify({"items": items, "count": len(items)})


@app.route("/api/restaurants/<restaurant_id>/menu", methods=["POST"])
@require_staff
def api_create_menu_item(user, restaurant_id: str):
    if not DATA_STORE.get_restaurant(restaurant_id):
        return jsonify({"error": "Restaurant not found."}), 404
    data = request.get_json(silent=True) or {}
    name = sanitize_str(data.get("name"), 120)
    price = safe_float(data.get("price"), -1.0)
    if len(name) < 2 or price <= 0:
        return jsonify({"error": "Valid item name and positive price are required."}), 400
    item = {
        "restaurant_id": restaurant_id,
        "item_id": gen_id("item"),
        "name": name,
        "description": sanitize_str(data.get("description"), 400),
        "category": sanitize_str(data.get("category"), 60) or "Mains",
        "price": price,
        "is_veg": bool(data.get("is_veg", False)),
        "is_bestseller": bool(data.get("is_bestseller", False)),
        "spice_level": sanitize_str(data.get("spice_level"), 20) or "Mild",
        "prep_time_min": safe_int(data.get("prep_time_min"), 15, 3, 90),
        "calories": safe_int(data.get("calories"), 420, 0, 4000),
        "available": bool(data.get("available", True)),
        "image_url": sanitize_str(data.get("image_url"), 300),
    }
    DATA_STORE.put_menu_item(item)
    return jsonify({"item": item, "message": "Menu item added."}), 201


@app.route("/api/restaurants/<restaurant_id>/menu/<item_id>", methods=["PUT"])
@require_staff
def api_update_menu_item(user, restaurant_id: str, item_id: str):
    item = DATA_STORE.get_menu_item(restaurant_id, item_id)
    if not item:
        return jsonify({"error": "Menu item not found."}), 404
    data = request.get_json(silent=True) or {}
    if "name" in data:
        name = sanitize_str(data["name"], 120)
        if len(name) < 2:
            return jsonify({"error": "Item name must be at least 2 characters."}), 400
        item["name"] = name
    if "description" in data:
        item["description"] = sanitize_str(data["description"], 400)
    if "category" in data:
        item["category"] = sanitize_str(data["category"], 60) or "Mains"
    if "price" in data:
        price = safe_float(data["price"], -1.0)
        if price <= 0:
            return jsonify({"error": "Price must be greater than zero."}), 400
        item["price"] = price
    if "spice_level" in data:
        item["spice_level"] = sanitize_str(data["spice_level"], 20) or "Mild"
    if "prep_time_min" in data:
        item["prep_time_min"] = safe_int(data["prep_time_min"], 15, 3, 90)
    if "calories" in data:
        item["calories"] = safe_int(data["calories"], 420, 0, 4000)
    if "image_url" in data:
        item["image_url"] = sanitize_str(data["image_url"], 300)
    for bfield in ["is_veg", "is_bestseller", "available"]:
        if bfield in data:
            item[bfield] = bool(data[bfield])
    DATA_STORE.put_menu_item(item)
    return jsonify({"item": item, "message": "Menu item updated."})


@app.route("/api/restaurants/<restaurant_id>/menu/<item_id>", methods=["DELETE"])
@require_staff
def api_delete_menu_item(user, restaurant_id: str, item_id: str):
    if not DATA_STORE.delete_menu_item(restaurant_id, item_id):
        return jsonify({"error": "Menu item not found."}), 404
    return jsonify({"message": "Menu item deleted."})


# ---------------------------------------------------------------------------
# REST API - Cart
# ---------------------------------------------------------------------------
@app.route("/api/cart", methods=["GET"])
def api_get_cart():
    return jsonify(compute_cart_summary())


@app.route("/api/cart/items", methods=["POST"])
def api_add_to_cart():
    data = request.get_json(silent=True) or {}
    restaurant_id = sanitize_str(data.get("restaurant_id"), 60)
    item_id = sanitize_str(data.get("item_id"), 60)
    qty = safe_int(data.get("qty", 1), 1, 1, 20)
    replace_cart = bool(data.get("replace_cart", False))

    restaurant = DATA_STORE.get_restaurant(restaurant_id)
    if not restaurant:
        return jsonify({"error": "Restaurant not found."}), 404
    if not restaurant.get("is_open", True):
        return jsonify({"error": f"{restaurant['name']} is currently closed."}), 400
    menu_item = DATA_STORE.get_menu_item(restaurant_id, item_id)
    if not menu_item or not menu_item.get("available", True):
        return jsonify({"error": "This dish is currently unavailable."}), 404

    cart = get_raw_cart()
    if cart.get("restaurant_id") and cart["restaurant_id"] != restaurant_id and cart.get("items"):
        if not replace_cart:
            existing_rest = DATA_STORE.get_restaurant(cart["restaurant_id"])
            return jsonify(
                {
                    "error": f"Your cart contains items from {existing_rest['name'] if existing_rest else 'another restaurant'}. Replace cart?",
                    "code": "DIFFERENT_RESTAURANT",
                    "current_restaurant": existing_rest["name"] if existing_rest else "",
                    "new_restaurant": restaurant["name"],
                }
            ), 409
        cart = {"restaurant_id": restaurant_id, "items": {}, "promo_code": ""}

    cart["restaurant_id"] = restaurant_id
    cart["items"][item_id] = min(20, cart["items"].get(item_id, 0) + qty)
    session["cart"] = cart
    session.modified = True
    summary = compute_cart_summary()
    return jsonify({"message": f"Added {menu_item['name']} to cart.", **summary})


@app.route("/api/cart/items/<item_id>", methods=["PUT"])
def api_update_cart_item(item_id: str):
    data = request.get_json(silent=True) or {}
    qty = safe_int(data.get("qty", 0), 0, 0, 20)
    cart = get_raw_cart()
    if qty <= 0:
        cart["items"].pop(item_id, None)
    else:
        cart["items"][item_id] = qty
    if not cart["items"]:
        cart = {"restaurant_id": None, "items": {}, "promo_code": ""}
    session["cart"] = cart
    session.modified = True
    return jsonify(compute_cart_summary())


@app.route("/api/cart/items/<item_id>", methods=["DELETE"])
def api_remove_cart_item(item_id: str):
    cart = get_raw_cart()
    cart["items"].pop(item_id, None)
    if not cart["items"]:
        cart = {"restaurant_id": None, "items": {}, "promo_code": ""}
    session["cart"] = cart
    session.modified = True
    return jsonify(compute_cart_summary())


@app.route("/api/cart", methods=["DELETE"])
def api_clear_cart():
    session["cart"] = {"restaurant_id": None, "items": {}, "promo_code": ""}
    session.modified = True
    return jsonify({"message": "Cart cleared.", **compute_cart_summary()})


@app.route("/api/cart/promo", methods=["POST"])
def api_apply_promo():
    data = request.get_json(silent=True) or {}
    code = sanitize_str(data.get("code"), 30).upper()
    cart = get_raw_cart()
    if not code:
        cart["promo_code"] = ""
        session["cart"] = cart
        session.modified = True
        return jsonify({"message": "Promo code removed.", **compute_cart_summary()})
    promo = DATA_STORE.get_promo(code)
    if not promo or not promo.get("active", True):
        return jsonify({"error": f"Promo code '{code}' is invalid or expired."}), 400
    cart["promo_code"] = code
    session["cart"] = cart
    session.modified = True
    summary = compute_cart_summary()
    if not summary["promo_code"]:
        return jsonify({"error": summary["promo_message"], **summary}), 400
    return jsonify({"message": summary["promo_message"], **summary})


# ---------------------------------------------------------------------------
# REST API - Orders Lifecycle & SNS Notifications
# ---------------------------------------------------------------------------
@app.route("/api/orders", methods=["GET"])
def api_list_orders():
    user = get_current_user()
    status_filter = sanitize_str(request.args.get("status", ""), 40)
    if user:
        orders = DATA_STORE.list_orders() if is_staff(user) else DATA_STORE.list_orders(user_id=user["user_id"])
    else:
        guest_ids = set(session.get("guest_orders", []))
        orders = [o for o in DATA_STORE.list_orders() if o["order_id"] in guest_ids]
    if status_filter and status_filter != "All":
        orders = [o for o in orders if o.get("status") == status_filter]
    return jsonify({"orders": orders, "count": len(orders)})


@app.route("/api/orders", methods=["POST"])
def api_place_order():
    summary = compute_cart_summary()
    if not summary["items"] or not summary["restaurant"]:
        return jsonify({"error": "Your cart is empty. Add delicious items before checking out."}), 400

    restaurant = summary["restaurant"]
    min_order = float(restaurant.get("min_order", 0))
    if summary["subtotal"] < min_order:
        return jsonify({"error": f"Minimum order for {restaurant['name']} is ₹{min_order:.0f}."}), 400

    data = request.get_json(silent=True) or {}
    user = get_current_user()
    customer_name = sanitize_str(data.get("customer_name") or (user["name"] if user else ""), 80)
    customer_email = sanitize_str(data.get("customer_email") or (user["email"] if user else ""), 120).lower()
    customer_phone = sanitize_str(data.get("customer_phone") or (user["phone"] if user else ""), 25)
    delivery_address = sanitize_str(data.get("delivery_address") or (user["address"] if user else ""), 260)
    instructions = sanitize_str(data.get("instructions"), 240)
    payment_method = sanitize_str(data.get("payment_method", "UPI"), 30)
    if payment_method not in {"UPI", "Card", "COD"}:
        payment_method = "UPI"
    tip = safe_float(data.get("tip", 0), 0.0, 0.0, 500.0)
    sns_opt_in = bool(data.get("sns_opt_in", True))

    if len(customer_name) < 2:
        return jsonify({"error": "Please enter recipient name."}), 400
    if not is_valid_email(customer_email):
        return jsonify({"error": "Please enter a valid email address for order updates."}), 400
    if not is_valid_phone(customer_phone):
        return jsonify({"error": "Please enter a valid phone number."}), 400
    if len(delivery_address) < 8:
        return jsonify({"error": "Please enter a complete delivery address."}), 400

    order_id = gen_id("ord")
    now_iso = utc_now_iso()
    final_total = round(summary["total"] + tip, 2)
    eta = safe_int(restaurant.get("delivery_time_min", 28), 28, 10, 90) + 5

    order = {
        "order_id": order_id,
        "user_id": user["user_id"] if user else "guest",
        "customer_name": customer_name,
        "customer_email": customer_email,
        "customer_phone": customer_phone,
        "restaurant_id": restaurant["restaurant_id"],
        "restaurant_name": restaurant["name"],
        "items": [
            {
                "item_id": i["item_id"],
                "name": i["name"],
                "price": i["price"],
                "qty": i["qty"],
                "is_veg": i["is_veg"],
            }
            for i in summary["items"]
        ],
        "subtotal": summary["subtotal"],
        "delivery_fee": summary["delivery_fee"],
        "tax": summary["tax"],
        "discount": summary["effective_discount"],
        "tip": tip,
        "total": final_total,
        "promo_code": summary["promo_code"],
        "payment_method": payment_method,
        "delivery_address": delivery_address,
        "instructions": instructions,
        "status": "Placed",
        "status_history": [
            {
                "status": "Placed",
                "timestamp": now_iso,
                "note": f"Order placed ({payment_method}) and sent to {restaurant['name']}.",
            }
        ],
        "eta_minutes": eta,
        "rider_name": "Assigning soon",
        "sns_opt_in": sns_opt_in,
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    DATA_STORE.put_order(order)

    if not user:
        guest_orders = session.get("guest_orders", [])
        guest_orders.append(order_id)
        session["guest_orders"] = guest_orders[-20:]

    # Clear cart after successful order creation
    session["cart"] = {"restaurant_id": None, "items": {}, "promo_code": ""}
    session.modified = True

    item_summary = ", ".join(f"{i['qty']}x {i['name']}" for i in order["items"][:4])
    sns_record = None
    if sns_opt_in:
        sns_record = NOTIFIER.publish(
            event_type="ORDER_PLACED",
            subject=f"Order Confirmed: {order_id} - {restaurant['name']}",
            message=(
                f"Hi {customer_name}, your order {order_id} from {restaurant['name']} "
                f"({item_summary}) totaling ₹{final_total:.2f} has been placed! "
                f"Estimated delivery: ~{eta} mins."
            ),
            order_id=order_id,
            recipient=customer_email,
        )

    return jsonify(
        {
            "order": order,
            "notification": sns_record,
            "message": f"Order {order_id} placed successfully!",
        }
    ), 201


@app.route("/api/orders/<order_id>", methods=["GET"])
def api_get_order(order_id: str):
    order = DATA_STORE.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    user = get_current_user()
    guest_orders = set(session.get("guest_orders", []))
    if not is_staff(user) and (not user or order.get("user_id") != user["user_id"]) and order_id not in guest_orders:
        return jsonify({"error": "Forbidden."}), 403
    notifications = DATA_STORE.list_notifications(order_id=order_id, limit=50)
    return jsonify({"order": order, "notifications": notifications})


@app.route("/api/orders/<order_id>/status", methods=["PUT"])
@require_staff
def api_update_order_status(user, order_id: str):
    order = DATA_STORE.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    data = request.get_json(silent=True) or {}
    new_status = sanitize_str(data.get("status"), 30)
    note = sanitize_str(data.get("note"), 200)
    rider_name = sanitize_str(data.get("rider_name"), 60)

    if new_status not in ORDER_STATUSES:
        return jsonify({"error": f"Invalid status. Allowed: {', '.join(ORDER_STATUSES)}"}), 400
    current = order["status"]
    if new_status != current and new_status not in VALID_STATUS_TRANSITIONS.get(current, []):
        return jsonify({"error": f"Cannot transition order from '{current}' to '{new_status}'."}), 400

    now_iso = utc_now_iso()
    order["status"] = new_status
    order["updated_at"] = now_iso
    if rider_name:
        order["rider_name"] = rider_name
    elif new_status == "Out for Delivery" and order.get("rider_name") == "Assigning soon":
        order["rider_name"] = "Arjun Rao"

    eta_map = {"Placed": 30, "Confirmed": 26, "Preparing": 18, "Out for Delivery": 10, "Delivered": 0, "Cancelled": 0}
    order["eta_minutes"] = eta_map.get(new_status, order.get("eta_minutes", 15))

    default_notes = {
        "Confirmed": f"{order['restaurant_name']} accepted your order.",
        "Preparing": "Kitchen started freshly preparing your dishes.",
        "Out for Delivery": f"Rider {order['rider_name']} picked up your order and is on the way.",
        "Delivered": "Order delivered successfully. Enjoy your meal!",
        "Cancelled": "Order cancelled by operations team. Refund initiated if prepaid.",
    }
    order.setdefault("status_history", []).append(
        {"status": new_status, "timestamp": now_iso, "note": note or default_notes.get(new_status, "")}
    )
    DATA_STORE.put_order(order)

    event_type = STATUS_TO_SNS_EVENT.get(new_status, "ORDER_UPDATED")
    sns_record = NOTIFIER.publish(
        event_type=event_type,
        subject=f"Order {order_id} Update: {new_status}",
        message=(
            f"Hi {order['customer_name']}, your order {order_id} from {order['restaurant_name']} "
            f"is now '{new_status}'. {note or default_notes.get(new_status, '')}"
        ),
        order_id=order_id,
        recipient=order.get("customer_email", "customer"),
        severity="WARNING" if new_status == "Cancelled" else "INFO",
    )
    return jsonify({"order": order, "notification": sns_record, "message": f"Order updated to {new_status}."})


@app.route("/api/orders/<order_id>/cancel", methods=["POST"])
def api_cancel_order(order_id: str):
    order = DATA_STORE.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    user = get_current_user()
    guest_orders = set(session.get("guest_orders", []))
    if not is_staff(user) and (not user or order.get("user_id") != user["user_id"]) and order_id not in guest_orders:
        return jsonify({"error": "Forbidden."}), 403
    if order["status"] not in {"Placed", "Confirmed"}:
        return jsonify({"error": f"Orders in '{order['status']}' stage cannot be cancelled."}), 400

    now_iso = utc_now_iso()
    order["status"] = "Cancelled"
    order["eta_minutes"] = 0
    order["updated_at"] = now_iso
    order.setdefault("status_history", []).append(
        {"status": "Cancelled", "timestamp": now_iso, "note": "Cancelled by customer."}
    )
    DATA_STORE.put_order(order)
    sns_record = NOTIFIER.publish(
        event_type="ORDER_CANCELLED",
        subject=f"Order Cancelled: {order_id}",
        message=f"Your order {order_id} from {order['restaurant_name']} (₹{order['total']:.2f}) has been cancelled. Any prepaid amount will be refunded in 2-3 business days.",
        order_id=order_id,
        recipient=order.get("customer_email", "customer"),
        severity="WARNING",
    )
    return jsonify({"order": order, "notification": sns_record, "message": "Order cancelled."})


@app.route("/api/orders/<order_id>/reorder", methods=["POST"])
def api_reorder(order_id: str):
    order = DATA_STORE.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    rid = order["restaurant_id"]
    restaurant = DATA_STORE.get_restaurant(rid)
    if not restaurant:
        return jsonify({"error": "That restaurant is no longer available."}), 404
    items_map: Dict[str, int] = {}
    for entry in order.get("items", []):
        m = DATA_STORE.get_menu_item(rid, entry["item_id"])
        if m and m.get("available", True):
            items_map[entry["item_id"]] = min(20, int(entry.get("qty", 1)))
    if not items_map:
        return jsonify({"error": "None of the dishes from that order are currently available."}), 400
    session["cart"] = {"restaurant_id": rid, "items": items_map, "promo_code": ""}
    session.modified = True
    return jsonify({"message": f"Re-added items from {restaurant['name']} to your cart.", **compute_cart_summary()})


@app.route("/api/orders/<order_id>", methods=["DELETE"])
@require_staff
def api_delete_order(user, order_id: str):
    if not DATA_STORE.delete_order(order_id):
        return jsonify({"error": "Order not found."}), 404
    return jsonify({"message": f"Order {order_id} deleted."})


# ---------------------------------------------------------------------------
# REST API - Reviews
# ---------------------------------------------------------------------------
@app.route("/api/restaurants/<restaurant_id>/reviews", methods=["GET"])
def api_list_reviews(restaurant_id: str):
    if not DATA_STORE.get_restaurant(restaurant_id):
        return jsonify({"error": "Restaurant not found."}), 404
    return jsonify({"reviews": DATA_STORE.list_reviews(restaurant_id)})


@app.route("/api/restaurants/<restaurant_id>/reviews", methods=["POST"])
def api_add_review(restaurant_id: str):
    restaurant = DATA_STORE.get_restaurant(restaurant_id)
    if not restaurant:
        return jsonify({"error": "Restaurant not found."}), 404
    data = request.get_json(silent=True) or {}
    user = get_current_user()
    rating = safe_int(data.get("rating"), 0, 1, 5)
    comment = sanitize_str(data.get("comment"), 500)
    reviewer_name = sanitize_str(data.get("user_name") or (user["name"] if user else "Foodie Guest"), 60)

    if rating < 1 or rating > 5:
        return jsonify({"error": "Please select a star rating between 1 and 5."}), 400
    if len(comment) < 5:
        return jsonify({"error": "Please share a short review (at least 5 characters)."}), 400

    review = {
        "restaurant_id": restaurant_id,
        "review_id": gen_id("rev"),
        "user_id": user["user_id"] if user else "guest",
        "user_name": reviewer_name,
        "rating": rating,
        "comment": comment,
        "created_at": utc_now_iso(),
    }
    DATA_STORE.put_review(review)
    recalculate_restaurant_rating(restaurant_id)
    NOTIFIER.publish(
        event_type="REVIEW_SUBMITTED",
        subject=f"New {rating}★ Review for {restaurant['name']}",
        message=f"{reviewer_name} rated {restaurant['name']} {rating}/5: \"{comment}\"",
        order_id=sanitize_str(data.get("order_id", "REVIEW"), 40),
        recipient="partner@cravecloud.demo",
    )
    updated_rest = DATA_STORE.get_restaurant(restaurant_id)
    return jsonify({"review": review, "restaurant": updated_rest, "message": "Thank you for your review!"}), 201


# ---------------------------------------------------------------------------
# REST API - SNS Notifications
# ---------------------------------------------------------------------------
@app.route("/api/notifications", methods=["GET"])
def api_list_notifications():
    order_id = sanitize_str(request.args.get("order_id", ""), 40) or None
    limit = safe_int(request.args.get("limit", 50), 50, 1, 200)
    user = get_current_user()
    notes = DATA_STORE.list_notifications(order_id=order_id, limit=limit)
    if user and not is_staff(user):
        user_order_ids = {o["order_id"] for o in DATA_STORE.list_orders(user_id=user["user_id"])}
        notes = [
            n for n in notes if n.get("order_id") in user_order_ids or n.get("recipient") == user.get("email")
        ]
    return jsonify({"notifications": notes, "mode": INIT_STATUS["active_mode"]})


@app.route("/api/notifications/test", methods=["POST"])
@require_staff
def api_test_notification(user):
    data = request.get_json(silent=True) or {}
    subject = sanitize_str(data.get("subject"), 100) or "CraveCloud SNS Connectivity Test"
    message = sanitize_str(data.get("message"), 400) or (
        f"Test notification triggered by {user['name']} at {utc_now_iso()} "
        f"in {INIT_STATUS['active_mode'].upper()} mode."
    )
    record = NOTIFIER.publish(
        event_type="TEST_NOTIFICATION",
        subject=subject,
        message=message,
        order_id="SYSTEM-TEST",
        recipient=user["email"],
    )
    return jsonify({"notification": record, "message": f"SNS test notification status: {record['status']}."})


@app.route("/api/notifications", methods=["DELETE"])
@require_staff
def api_clear_notifications(user):
    removed = DATA_STORE.clear_notifications()
    return jsonify({"message": f"Cleared {removed} notification log entries."})


# ---------------------------------------------------------------------------
# REST API - Admin Analytics
# ---------------------------------------------------------------------------
@app.route("/api/admin/stats", methods=["GET"])
@require_staff
def api_admin_stats(user):
    restaurants = DATA_STORE.list_restaurants()
    orders = DATA_STORE.list_orders()
    menu_items = DATA_STORE.list_menu_items()
    notifications = DATA_STORE.list_notifications(limit=200)
    return jsonify(
        {
            "stats": compute_admin_stats(restaurants, orders, menu_items, notifications),
            "system": get_system_status_dict(),
        }
    )


# ---------------------------------------------------------------------------
# Application Entrypoint
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    port = safe_int(os.environ.get("PORT", 5000), 5000, 1, 65535)
    debug = os.environ.get("FLASK_DEBUG", "0") == "1"
    logger.info("Starting CraveCloud on http://127.0.0.1:%s (mode=%s)", port, INIT_STATUS["active_mode"])
    app.run(host="127.0.0.1", port=port, debug=debug)
