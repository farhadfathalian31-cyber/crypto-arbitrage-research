# Crypto Arbitrage Research — Protocol v1.3

## 1. Scope
- Independent research project.
- Exchanges: Nobitex and Wallex only.
- H1: USDT/IRT arbitrage.
- Public market data only; GET requests only.
- No real trading, order placement, wallet connection, signing, deposits, withdrawals, or transfers.
- No trading API keys.
- The meme-coin project is explicitly out of scope.

## 2. Repository and execution
- This repository is separate from all existing projects.
- No changes to existing bots or repositories.
- H1 pilot duration: 48 hours.
- Main research duration: 30 calendar days.
- Protocol and code hashes must be committed before data collection.
- All timestamps and reports use UTC.

## 3. Sampling and data validity
- Main pair USDT/IRT: sample every 15 seconds.
- Up to four exploratory common pairs: sample every 60 seconds.
- Exploratory pairs selected by 24-hour volume at lock date, not by spread.
- Valid snapshot: exchange receive-time delta <= 5 seconds, order-book age <= 30 seconds, complete and not halted.
- Main 15-minute window: at least 30 of 60 valid snapshots.
- Exploratory 15-minute window: at least 8 of 15 valid snapshots.
- Valid UTC day: at least 90% of 96 intervals.
- Main run: 30 calendar days, coverage >= 95%, at least 28 valid days, and at least 10,000 valid main snapshots.
- Retry policy: maximum 3 retries after 2, 4, and 8 seconds; otherwise mark invalid.

## 4. Runtime and continuity
- Each job maximum duration: 5 hours 30 minutes.
- Use concurrency groups.
- Chain jobs only after successful completion, with a bounded counter.
- GitHub token permissions: actions: write only where required.
- A successful 48-hour pilot does not guarantee 30-day continuity.

## 5. Fees and execution simulation
- Use official fee pages as of the protocol lock date.
- If official fees cannot be verified, fallback assumptions:
  - IRT: 0.35% per side.
  - USDT: 0.15% per side.
- Sensitivity analysis:
  - IRT: 0.25% per side.
  - USDT: 0.13% per side.
- Simulated order size: $50 equivalent.
- Use top five asks and bids, including fees, lot sizes, and minimum order rules.
- Insufficient top-five depth is recorded as "عمق ناکافی".
- Slippage is derived only from order-book depth.

## 6. Opportunity definition
- An opportunity begins after two consecutive valid net-positive snapshots.
- Its recorded value is the second positive snapshot.
- It ends after two consecutive valid snapshots with
