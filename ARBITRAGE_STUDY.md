# مطالعه‌ی سودآوری آربیتراژ USDT/IRT بین Nobitex و Bitpin (فقط‌خواندنی)

هدف: **اثبات یا رد** سودآوری با سرمایه‌ی فرضی ۴ میلیون تومان، نه ساختن سیگنال.
ابزار فقط درخواست GET عمومی می‌فرستد؛ بدون API key، بدون Authorization، بدون سفارش، بدون انتقال پول.
هیچ فایل قبلی (PROTOCOL.md، پروبِ Bitpin، workflowهای قبلی) تغییر نمی‌کند.

## فایل‌ها
- `arbitrage_profit_study.py` — دو دستور: `collect` (جمع‌آوری) و `analyze` (تحلیل آفلاین)
- `test_arbitrage_profit_study.py` — ۴۶ تست
- `.github/workflows/arbitrage-profit-study.yml` — اجرای دستی (تست کوتاه / تکه‌های پایلوت)

## اجرا
1. **تست کوتاه**: Actions → arbitrage-profit-study → Run workflow با `duration_minutes=5`.
2. در artifact فایل `report.md` را ببین. اگر `fetch.errors` پر از `nobitex: HTTP 403` بود، یعنی Nobitex از سرور GitHub (خارج ایران) جواب نمی‌دهد و پایلوت روی GitHub بی‌معناست.
3. **پایلوت ۷۲ ساعته**: ۱۳ بار اجرا با `duration_minutes=330` (هر اجرا حداکثر ۶ ساعت)، یا خط‌های `schedule` داخل workflow را از کامنت دربیاور (بعد از پایلوت دوباره کامنت کن).
4. تحلیل نهایی روی همه‌ی تکه‌ها:
   `python arbitrage_profit_study.py analyze --input samples_1.jsonl samples_2.jsonl ... --out-dir report`

## خروجی‌ها
`samples.csv` (هر نمونه، هر جهت، هر حجم: لبه‌ی ناخالص، slippage، وضعیت/دلیل رد) · `opportunities.csv` (هر فرصت: شروع، پایان، مدت، عمق کافی، نتیجه) · `trades.csv` · `report.json` · `report.md` (گزارش سود خالص).

## سه سناریو
- `prefunded_ideal`: موجودی آماده روی هر دو صرافی، بدون محدودیت موجودی (سقف تئوری).
- `prefunded_split`: ۴ میلیون به ۴ قسمت مساوی (IRT و USDT روی هر صرافی)، با دفتر موجودی و بدون rebalance.
- `all_in_bitpin`: همه‌ی سرمایه روی Bitpin؛ فقط خرید در Bitpin → برداشت USDT → فروش در Nobitex بعد از تأخیر انتقال، با دفترچه‌ی قیمت همان لحظه‌ی بعد.

حجم‌ها: ۵۰۰هزار، ۱، ۲ و ۴ میلیون تومان؛ قیمت با walk کردن عمق دفتر سفارش محاسبه می‌شود.

## فرض‌های راستی‌آزمایی‌نشده (UNVERIFIED)
- **کارمزدها**: از منبع رسمی تأیید نشده‌اند؛ فقط سناریو هستند (۰، ۰٫۲٪، ۰٫۳۵٪، ۰٫۵٪ برای هر دو طرف). با `--fee-scenario name:bitpin:nobitex` عوض کن.
- **کارمزد برداشت USDT** (۰/۱/۳) و **تأخیر انتقال** (۶۰۰ ثانیه): سناریو.
- **واحد قیمت** (تومان/ریال): نسبت قیمت دو صرافی خودکار تشخیص داده می‌شود؛ واحد Bitpin تومان فرض شده (`--bitpin-unit`).
- دفتر سفارش Bitpin زمان‌نشان ندارد؛ تازگی فقط برای Nobitex (`lastUpdate`) سنجیده می‌شود.
- نمونه‌برداری REST هر ۱۵ ثانیه است؛ فرصت‌های کوتاه‌تر دیده نمی‌شوند (WebSocket در این نسخه نیست).
- اندازه‌ی لات/تیک، حداقل سفارش، تأخیر API، خطر پر نشدن سفارش و هزینه‌ی بازگرداندن موجودی مدل نشده‌اند؛ نتیجه **خوش‌بینانه** است.

## قواعد ثابتِ از پیش تعیین‌شده (بعد از دیدن داده تغییر نمی‌کنند)
نمونه‌ی معتبر: اختلاف زمان دریافت دو طرف ≤ ۵ ثانیه و سن دفتر Nobitex ≤ ۳۰ ثانیه · فرصت = ۲ نمونه‌ی مثبتِ پیاپی، ورود در نمونه‌ی بعد (سود در همان نمونه حتی اگر منفی شده باشد حساب می‌شود) · پایان بعد از ۲ نمونه‌ی غیرمثبت · ۵ دقیقه re-arm.
حکم فقط وقتی داده ≥ ۶۴٫۸ ساعت و ≥ ۳۰ معامله باشد صادر می‌شود: `REFUTED_IN_SAMPLE` یا `POSITIVE_IN_SAMPLE_NOT_PROVEN`. هرگز «ثابت‌شده» گفته نمی‌شود، چون ۷۲ ساعت فقط پایلوت است.

## دلایل رد (در گزارش شمارش می‌شوند)
`INSUFFICIENT_DEPTH_BUY/SELL` · `NET_NOT_POSITIVE_AFTER_COSTS` · `INSUFFICIENT_BALANCE_SPLIT` · `SINGLE_SAMPLE_NOT_PERSISTENT` · `REARM_COOLDOWN` · `CAPITAL_IN_TRANSFER` · `NO_VALID_SAMPLE_AFTER_TRANSFER_DELAY` · `PAIR_SKEW` · `NOBITEX_STALE` · `NOBITEX_NO_TIMESTAMP` · `FETCH_ERROR_*` · `UNIT_MISMATCH` · `CROSSED_BOOK`
