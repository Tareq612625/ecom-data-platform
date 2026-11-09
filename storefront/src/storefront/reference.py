"""Static reference data for a Bangladeshi marketplace.

Brand, seller and courier names are invented on purpose: the simulator produces delivery and
payment performance numbers, and those must never look like facts about real companies.
Payment *methods* (bKash, Nagad, Rocket) are the country's standard payment rails.
"""

from __future__ import annotations

from datetime import date

# division -> districts; weights roughly follow online-order share
DIVISIONS: dict[str, tuple[str, ...]] = {
    "Dhaka": ("Dhaka", "Gazipur", "Narayanganj", "Tangail", "Faridpur"),
    "Chattogram": ("Chattogram", "Cox's Bazar", "Cumilla", "Noakhali"),
    "Khulna": ("Khulna", "Jashore", "Kushtia"),
    "Rajshahi": ("Rajshahi", "Bogura", "Pabna"),
    "Sylhet": ("Sylhet", "Moulvibazar", "Habiganj"),
    "Barishal": ("Barishal", "Patuakhali"),
    "Rangpur": ("Rangpur", "Dinajpur"),
    "Mymensingh": ("Mymensingh", "Jamalpur"),
}
DIVISION_WEIGHTS: dict[str, float] = {
    "Dhaka": 0.42, "Chattogram": 0.18, "Khulna": 0.08, "Rajshahi": 0.08,
    "Sylhet": 0.08, "Barishal": 0.05, "Rangpur": 0.06, "Mymensingh": 0.05,
}

# top category -> (sub categories, price range BDT, return probability, has sizes)
CATEGORIES: dict[str, tuple[tuple[str, ...], tuple[int, int], float, bool]] = {
    "Electronics": (("Mobile Phones", "Laptops", "Audio", "Accessories"), (400, 85000), 0.05, False),
    "Fashion": (("Men's Clothing", "Women's Clothing", "Footwear", "Watches"), (350, 6000), 0.12, True),
    "Home & Living": (("Kitchen", "Furniture", "Decor"), (250, 25000), 0.04, False),
    "Beauty": (("Skincare", "Makeup", "Fragrance"), (200, 4500), 0.05, False),
    "Groceries": (("Snacks", "Beverages", "Staples"), (60, 2500), 0.02, False),
    "Sports": (("Fitness", "Cricket", "Cycling"), (300, 30000), 0.05, True),
    "Books": (("Fiction", "Academic"), (150, 1800), 0.02, False),
    "Toys & Kids": (("Toys", "Baby Care"), (200, 5000), 0.04, False),
}
CATEGORY_WEIGHTS: dict[str, float] = {
    "Electronics": 0.22, "Fashion": 0.26, "Home & Living": 0.12, "Beauty": 0.12,
    "Groceries": 0.10, "Sports": 0.06, "Books": 0.05, "Toys & Kids": 0.07,
}

# return reasons per top category (weights)
RETURN_REASONS: dict[str, dict[str, float]] = {
    "Electronics": {"damaged": 0.35, "wrong_item": 0.15, "fake_product": 0.25,
                    "changed_mind": 0.15, "late_delivery": 0.10},
    "Fashion": {"size_issue": 0.50, "wrong_item": 0.15, "changed_mind": 0.20,
                "damaged": 0.05, "late_delivery": 0.10},
}
DEFAULT_RETURN_REASONS = {"damaged": 0.35, "wrong_item": 0.20, "changed_mind": 0.30, "late_delivery": 0.15}

SIZES = ("S", "M", "L", "XL")
SHOE_SIZES = ("39", "40", "41", "42", "43")
COLORS = ("Black", "White", "Blue", "Red", "Green", "Grey", "Maroon")

BRANDS = (
    "Nexon", "Aurora", "Padma Craft", "Meghna Tech", "Jamuna Home", "Shapla", "Bakul Beauty",
    "Rupali", "Sabuj", "Akash Sports", "Tara Kids", "Nodi Books", "Shonar Bangla", "Lumin",
    "Volta", "Kashful", "Doel", "Krishnochura", "Hilsa Foods", "Sundori", "Borsha", "Shimul",
)
SELLER_WORDS = ("Padma", "Meghna", "Jamuna", "Karnaphuli", "Shapla", "Bakul", "Shonar", "Rupali",
                "Sabuj", "Akash", "Tara", "Nodi", "Kashful", "Doel", "Shimul", "Borsha")
SELLER_SUFFIXES = ("Traders", "Shop", "Mart", "Enterprise", "Bazar", "House", "Collection", "Store")

FIRST_NAMES = ("Rahim", "Karim", "Ayesha", "Fatema", "Nusrat", "Tanvir", "Sabbir", "Mehedi", "Sadia",
               "Farhana", "Rakib", "Arif", "Jannat", "Sumaiya", "Tahmid", "Imran", "Nabila", "Rafi",
               "Mim", "Shuvo", "Riya", "Anik", "Tania", "Hasan", "Priya", "Sourav", "Lamia", "Zubair")
LAST_NAMES = ("Hossain", "Rahman", "Ahmed", "Islam", "Chowdhury", "Khan", "Akter", "Sarkar", "Das",
              "Roy", "Uddin", "Miah", "Begum", "Biswas", "Talukder", "Mondal", "Saha", "Karim")
AREAS = ("Mirpur", "Uttara", "Dhanmondi", "Mohammadpur", "Banani", "Agrabad", "Panchlaish", "Sonadanga",
         "Shaheb Bazar", "Zindabazar", "Nathullabad", "Station Road", "College Road", "Sadar")

WAREHOUSES = (("Dhaka FC", "Dhaka"), ("Chattogram FC", "Chattogram"), ("Bogura FC", "Rajshahi"))

# name, service level, transit-time factor (1.0 = normal)
COURIERS = (
    ("SwiftParcel", "express", 0.8),
    ("Padma Express", "standard", 1.0),
    ("Megh Courier", "standard", 1.1),
    ("DeshDrop", "economy", 1.3),
    ("QuickBox", "express", 0.9),
)

PAYMENT_METHOD_WEIGHTS = {"cod": 0.45, "bkash": 0.28, "nagad": 0.12, "card": 0.10, "rocket": 0.05}
GATEWAY_PREFIX = {"bkash": "BK", "nagad": "NG", "rocket": "RK", "card": "CD"}
GATEWAY_FEE_PCT = {"bkash": 0.0150, "nagad": 0.0120, "rocket": 0.0140, "card": 0.0200}

# Fixed-date festivals (month, day, name, length in days, discount %).
FESTIVALS_FIXED = ((4, 14, "Pohela Boishakh Sale", 3, 12), (12, 16, "Victory Day Sale", 2, 10))
# Lunar festivals move every year (Eid ul-Fitr, Eid ul-Adha); approximate dates.
FESTIVALS_LUNAR: dict[int, tuple[tuple[date, str], ...]] = {
    2025: ((date(2025, 3, 31), "Eid ul-Fitr Sale"), (date(2025, 6, 7), "Eid ul-Adha Sale")),
    2026: ((date(2026, 3, 20), "Eid ul-Fitr Sale"), (date(2026, 5, 27), "Eid ul-Adha Sale")),
    2027: ((date(2027, 3, 10), "Eid ul-Fitr Sale"), (date(2027, 5, 17), "Eid ul-Adha Sale")),
}

# Dhaka-local hour-of-day demand profile (24 values, mean ≈ 1).
HOURLY_PROFILE = (
    0.35, 0.20, 0.12, 0.08, 0.08, 0.12, 0.30, 0.55, 0.80, 1.00, 1.10, 1.15,
    1.20, 1.20, 1.15, 1.10, 1.15, 1.25, 1.40, 1.55, 1.80, 1.90, 1.60, 0.95,
)
# Monday=0 … Sunday=6. Friday is the weekend day with the most browsing.
WEEKDAY_PROFILE = (1.00, 1.00, 0.98, 1.02, 1.12, 1.08, 0.95)

SEARCH_TERMS = ("mobile", "smart watch", "panjabi", "saree", "sneakers", "rice cooker", "lipstick",
                "earbuds", "cricket bat", "baby diaper", "novel", "blender", "power bank", "sunscreen")

# review text: sentiment -> language -> sentences
REVIEW_TEXT: dict[str, dict[str, tuple[str, ...]]] = {
    "positive": {
        "en": ("Product quality is excellent, exactly as described.", "Fast delivery, received in two days.",
               "Original product and well packed.", "Great value for the price."),
        "bn": ("পণ্যের মান খুব ভালো, বর্ণনার সাথে মিলে গেছে।", "খুব দ্রুত ডেলিভারি পেয়েছি।",
               "প্যাকেজিং খুব ভালো ছিল।", "দামের তুলনায় অনেক ভালো।"),
        "banglish": ("Product ta khub valo, description er moto e.", "Delivery onek fast chilo.",
                     "Original product, packing o valo.", "Dam hisebe khub valo jinis."),
    },
    "neutral": {
        "en": ("Product is okay for the price.", "Average quality, delivery was on time."),
        "bn": ("দামের তুলনায় ঠিক আছে।", "মান মোটামুটি, ডেলিভারি সময়মতো হয়েছে।"),
        "banglish": ("Dam hisebe thik ache.", "Quality motamuti, delivery time moto hoise."),
    },
    "negative": {
        "en": ("Delivery was very late.", "Wrong size sent, had to return it.", "Looks fake, not original.",
               "Product arrived damaged."),
        "bn": ("ডেলিভারি অনেক দেরিতে হয়েছে।", "ভুল সাইজ পাঠিয়েছে।", "পণ্যটি নকল মনে হচ্ছে।",
               "পণ্যটি ভাঙা অবস্থায় পেয়েছি।"),
        "banglish": ("Delivery onek late hoise.", "Size vul pathaise.", "Product ta fake mone hocche.",
                     "Product vanga obosthay paisi."),
    },
}
REVIEW_LANGUAGE_WEIGHTS = {"en": 0.35, "bn": 0.25, "banglish": 0.40}
