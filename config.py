"""
تنظیمات پروژه Bourse Tracker

ترتیب: اتصال‌ها ← زمان‌بندی ← صنایع و صندوق‌ها ← فیلترها ← خلاصه‌ی بازار
"""

import os
from dotenv import load_dotenv

# بارگذاری متغیرهای محیطی از فایل .env
load_dotenv()

# ========================================
# تلگرام
# ========================================
# ERROR_CHAT_ID و WATCHLIST_CHAT_ID اختیاری‌اند
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
ERROR_CHAT_ID = os.getenv("ERROR_CHAT_ID", "")
WATCHLIST_CHAT_ID = os.getenv("WATCHLIST_CHAT_ID", "")

# ========================================
# API
# ========================================
API_BASE_URL = os.getenv("API_BASE_URL")

# ========================================
# GitHub Gist
# ========================================
# Gist اصلی: دیداپ هشدارها
GIST_TOKEN = os.getenv("GIST_TOKEN")
GIST_ID = os.getenv("GIST_ID")

# Gist صف‌ها: اسنپ‌شات صف و تاریخچه‌ی سرانه (بدون فالبک به Gist اصلی)
QUEUE_GIST_TOKEN = os.getenv("QUEUE_GIST_TOKEN")
QUEUE_GIST_ID = os.getenv("QUEUE_GIST_ID")

# ========================================
# زمان‌بندی و لاگ
# ========================================
MARKET_START_TIME = "09:00"
MARKET_END_TIME = "13:00"

# روزهای کاری (0=شنبه تا 6=جمعه)
WORKING_DAYS = [0, 1, 2, 3, 4]

LOG_LEVEL = "INFO"
LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

# اگر API بگه بازار بسته‌ست، اجرا متوقف می‌شه
MARKET_CLOSED_STATES = ("closed",)

# ========================================
# ترتیب ارسال هشدارها
# ========================================
# اولویت ارسال؛ فیلترهای خارج از لیست آخر می‌رن
FILTER_SEND_ORDER = (
    "filter_17_buy_queue_supply",
    "filter_18_sell_queue_collect",
    "filter_16_price_cross_up",
    "filter_16_price_cross_down",
    "filter_3_watchlist",
    "filter_19_heavy_sarane_buy",
    "filter_14_buy_queue_simple",
    "filter_1_strong_buying",
    "filter_2_sarane_cross",
    "filter_5_pol_hagigi_ratio",
    "filter_8_swing_trade",
    "filter_4_range_mosbat",
    "filter_6_tick_time",
    "filter_12_bullish_marubozu",
    "filter_11_hoghooghi_haghighi_strong_buy",
    "filter_9_first_hour",
    "filter_7_suspicious_volume",
    "filter_15_suspicious_volume_weekly",
    "filter_13_sarane_diff",
    "filter_10_heavy_buy_queue",
)

# ========================================
# آستانه‌ی مشترک
# ========================================
# حداقل سرانه خرید (میلیون تومان) برای فیلترهای ۱، ۲، ۵، ۸، ۱۱، ۱۷ و ۱۹
MIN_SARANE_KHARID = 150

# واحدها: سرانه و اردر = میلیون تومان | ارزش صف = میلیارد تومان

# ========================================
# کدها و نام صنایع
# ========================================
INDUSTRY_CODES = [
    "01",
    "10",
    "11",
    "13",
    "14",
    "17",
    "19",
    "20",
    "21",
    "22",
    "23",
    "25",
    "27",
    "28",
    "29",
    "31",
    "32",
    "34",
    "38",
    "39",
    "40",
    "41",
    "42",
    "43",
    "44",
    "47",
    "49",
    "53",
    "54",
    "55",
    "56",
    "57",
    "58",
    "60",
    "64",
    "66",
    "67",
    "70",
    "72",
    "73",
    "74",
]

# نام صنایع (برای هشتگ)
INDUSTRY_NAMES = {
    "01": "زراعت",
    "10": "ذغال_سنگ",
    "11": "استخراج_نفت",
    "13": "کانه_فلزی",
    "14": "سایر_معادن",
    "17": "منسوجات",
    "19": "محصولات_چرمی",
    "20": "محصولات_چوبی",
    "21": "محصولات_کاغذ",
    "22": "انتشار_و_چاپ",
    "23": "فرآورده_نفتی",
    "25": "لاستیک",
    "27": "فلزات_اساسی",
    "28": "محصولات_فلزی",
    "29": "ماشین_آلات",
    "31": "دستگاه_های_برقی",
    "32": "وسایل_ارتباطی",
    "34": "خودرو",
    "38": "قند_و_شکر",
    "39": "چند_رشته_ای_صنعتی",
    "40": "تامین_آب_برق_گاز",
    "41": "جمع_آوری_تصفیه_و_توزیع_آب",
    "42": "غذایی_بجز_قند",
    "43": "مواد_دارویی",
    "44": "شیمیایی",
    "47": "خرده_فروشی",
    "49": "کاشی_سرامیک",
    "53": "سیمان",
    "54": "کانی_غیرفلزی",
    "55": "هتل_رستوران",
    "56": "سرمایه_گذاری",
    "57": "بانک",
    "58": "سایر_مالی",
    "60": "حمل_نقل",
    "64": "رادیویی",
    "66": "بیمه_بازنشسته",
    "67": "اداره_بازارهای_مالی",
    "70": "انبوه_سازی",
    "72": "رایانه",
    "73": "اطلاعات_ارتباطات",
    "74": "فنی_مهندسی",
}

# ========================================
# صندوق‌ها
# ========================================
FUND_TYPES = {
    "index": {
        "slug": "index-funds",
        "name": "صندوق‌های شاخصی",
        "enabled": True,
    },
    "real_state": {
        "slug": "real-state-funds",
        "name": "صندوق‌های املاک",
        "enabled": True,
    },
    "fund_in_fund": {
        "slug": "fund-in-funds",
        "name": "صندوق‌های فراصندوق",
        "enabled": True,
    },
    "classic_stock": {
        "slug": "classic-stock-funds",
        "name": "صندوق‌های سهامی کلاسیک",
        "enabled": True,
    },
    "mixed": {
        "slug": "mixed-funds",
        "name": "صندوق‌های مختلط",
        "enabled": True,
    },
    "energy": {
        "slug": "energy-funds",
        "name": "صندوق‌های انرژی",
        "enabled": True,
    },
    "leveraged": {
        "slug": "leveraged-funds",
        "name": "صندوق‌های اهرمی",
        "enabled": True,
    },
    "sector": {
        "slug": "sector-funds",
        "name": "صندوق‌های بخشی",
        "enabled": True,
    },
    "project": {
        "slug": "project-funds",
        "name": "صندوق‌های پروژه‌ای",
        "enabled": True,
    },
}

# ========================================
# پین‌کردن خلاصه‌ی روزانه
# ========================================
# بات باید ادمین کانال با دسترسی Pin و Delete باشه
PIN_DAILY_SUMMARY = True          # خلاصه‌ی روزانه بعد از ارسال تو کانال اصلی پین بشه
DELETE_PIN_NOTICE = True          # پیام سرویسی «... پین شد» که تلگرام می‌ذاره حذف بشه
PIN_NOTICE_WAIT_SECONDS = 8       # حداکثر انتظار برای پیدا کردن پیام سرویسی (getUpdates)

# ========================================
# خلاصه‌ی بازار
# ========================================
# کلاس‌هایی که در «ارزش معاملات خرد» جمع می‌شن
MARKET_RETAIL_TURNOVER_CLASSES = ("stock", "equity_fund")

# ========================================
# فیلترها (به ترتیب شماره)
# ========================================

# ۱ - قدرت خرید قوی
STRONG_BUYING_CONFIG = {
    "min_value_to_avg_monthly": 1,
    "min_sarane_kharid": MIN_SARANE_KHARID,
    "min_godrat_kharid": 2,
    "godrat_greater_than_5day": True,
    "godrat_5day_multiplier": 2,
}

# ۲ - کراس سرانه خرید
SARANE_CROSS_CONFIG = {
    "sarane_kharid_greater_than_forosh": True,
    "min_value_to_avg_monthly": 0.5,
    "min_sarane_kharid": MIN_SARANE_KHARID,
    "max_buy_queue_value": 2,
}

# ۳ - واچ‌لیست شخصی (هشدار درصد تغییر)
PERSONAL_WATCHLIST = [
    "شپنا",
    "فملی",
    "رافزا",
    "فسوژ",
    "فزر",
    "حتاید",
    "هجرت",
    "دزاگرس",
    "غمایه",
    "فایرا",
    "شاروم",
    "کویر",
    "کمنگنز",
    "فنورد",
    "نارنج اهرم",
    "نور",
]
PERSONAL_WATCHLIST_THRESHOLD = 4
PERSONAL_WATCHLIST_SKIP_IF_BUY_QUEUE = True

# ۴ - رنج مثبت
range_mosbat = {
    "tick_diff_percent": 2.0,
    "min_value_to_avg_monthly": 0.5,
}

# ۵ - ورود پول حقیقی قوی
POL_HAGIGI_FILTER_CONFIG = {
    "min_pol_to_value_ratio": 0.5,
    "min_sarane_kharid": MIN_SARANE_KHARID,
    "min_godrat_kharid": 1.5,
}

# ۶ - تیک و ساعت
TICK_FILTER_CONFIG = {
    "first_to_low_ratio": 0.98,
    "last_to_first_ratio": 0.98,
    "tick_diff_percent": 2.0,
}

# ۷ - حجم مشکوک روزانه
SUSPICIOUS_VOLUME_CONFIG = {
    "min_value_to_avg_ratio": 2.0,
}

# ۸ - نوسان‌گیری
# price_limit_percent: دامنه‌ی نوسان هر نوع (سهام = default)
# دو نسبت پایین، کسری از همین دامنه‌اند
SWING_TRADE_CONFIG = {
    "price_limit_percent": {
        "default": 5.0,
        "classic_stock": 5.0,
        "leveraged": 8.0,
        "energy": 10.0,
        "real_state": 10.0,
    },
    "touch_floor_ratio": 2.8 / 3,
    "still_down_ratio": 1 / 3,
    "min_godrat_kharid": 2.0,
    "min_sarane_kharid": MIN_SARANE_KHARID,
    "min_value_to_avg_monthly": 1.0,
}

# ۹ - نیم ساعت اول
FIRST_HOUR_CONFIG = {
    "min_value_to_avg_ratio": 1.0,
    "start_hour": 9,
    "start_minute": 0,
    "end_hour": 9,
    "end_minute": 30,
}

# ۱۰ - صف خرید با اردر سنگین
HEAVY_BUY_QUEUE_CONFIG = {
    "min_buy_order": 100,
    "min_buy_queue_value": 5,
    "price_at_ceiling": True,
}

# ۱۱ - خرید قوی حقوقی و حقیقی
HOGHOOGHI_HAGHIGHI_STRONG_BUY_CONFIG = {
    "max_pol_hagigi_to_value": -0.3,
    "min_last_price_change_percent": 0,
    "min_sarane_kharid": MIN_SARANE_KHARID,
    "sarane_kharid_greater_than_forosh": True,
}

# ۱۲ - ماروبوزو صعودی با حجم
BULLISH_MARUBOZU_CONFIG = {
    "min_body_to_range_ratio": 0.9,
    "min_intraday_move_percent": 1.5,
    "min_value_to_avg_monthly": 1.0,
}

# ۱۳ - اختلاف سرانه بالا
SARANE_DIFF_CONFIG = {
    "min_sarane_diff": 100,
    "max_buy_queue_value": 2,
}

# ۱۴ - صف خرید تازه (سنگین‌تر از max با فیلتر ۱۰)
BUY_QUEUE_SIMPLE_CONFIG = {
    "min_buy_queue_value": 0.1,
    "max_buy_queue_value": 5,
}

# ۱۵ - حجم مشکوک هفتگی
SUSPICIOUS_VOLUME_WEEKLY_CONFIG = {
    "min_value_5_to_20_ratio": 3.0,
}

# ۱۶ - کراس قیمت
# مثال: {"شپنا": {"upper": 5000, "lower": 4500}}
PRICE_CROSS_WATCHLIST = {}

# ۱۷ (عرضه‌ی صف خرید) و ۱۸ (جمع شدن صف فروش)
QUEUE_TRACKER_CONFIG = {
    "enabled": True,
    "snapshot_refresh_minutes": 5,
    "snapshot_final_window_minutes": 10,
    "buy_supply": {
        "enabled": True,
        "min_queue_value": 5,
        "min_buy_order": 100,
        "min_godrat_kharid": 1,
        "min_sarane_kharid": MIN_SARANE_KHARID,
        # rearm: هشدار دوباره بعد از تموم شدن صف (0 = خاموش)
        "rearm_max_cycles": 4,
        "rearm_cooldown_minutes": 4,
    },
    "sell_collect": {
        "enabled": True,
        "min_queue_value": 5,
        "fallback_max_change_percent": -4.8,
        "rearm_max_cycles": 4,
        "rearm_cooldown_minutes": 4,
    },
}

# ۱۹ - سرانه خرید سنگین نسبت به میانگین روزهای قبل
# تاریخچه روزی یک‌بار بعد از بسته شدن بازار ذخیره می‌شه
HEAVY_SARANE_CONFIG = {
    "enabled": True,
    "history_days": 20,
    "max_file_kb": 800,
    "avg_window_days": 10,
    "weekly_days": 5,
    "weekly_min_days": 3,
    "min_history_days": 5,
    "min_ratio_to_avg": 2.5,
    "min_value_to_avg_monthly": 1,
    "min_godrat_kharid": 1,
    "min_sarane_kharid": MIN_SARANE_KHARID,
    "min_symbols_to_save": 100,
    "min_symbols_ratio_vs_prev": 0.9,
    "save_not_after": "13:15",
}

# ========================================
# خلاصه‌ی بازار
# ========================================
# حداقل سهم صنعت از ارزش معاملات برای حضور در رتبه‌بندی سرانه (0 = خاموش)
SUMMARY_SARANE_MIN_VALUE_SHARE_PCT = 0.3


# ========================================
# اعتبارسنجی تنظیمات
# ========================================
def validate_config():
    """بررسی صحت تنظیمات"""
    errors = []

    if not TELEGRAM_BOT_TOKEN:
        errors.append("TELEGRAM_BOT_TOKEN تنظیم نشده است")

    if not TELEGRAM_CHAT_ID:
        errors.append("TELEGRAM_CHAT_ID تنظیم نشده است")

    if not API_BASE_URL:
        errors.append("API_BASE_URL تنظیم نشده است")

    if not GIST_TOKEN:
        errors.append("GIST_TOKEN تنظیم نشده است")

    if not GIST_ID:
        errors.append("GIST_ID تنظیم نشده است")

    multiplier = STRONG_BUYING_CONFIG.get("godrat_5day_multiplier")
    if not isinstance(multiplier, (int, float)) or isinstance(multiplier, bool) or multiplier <= 0:
        errors.append(
            f"STRONG_BUYING_CONFIG['godrat_5day_multiplier'] باید عدد مثبت باشد "
            f"(مقدار فعلی: {multiplier!r})"
        )

    if errors:
        raise ValueError("خطاهای تنظیمات:\n" + "\n".join(errors))

    return True
