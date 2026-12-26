
# Crypto Arbitrage Research — Protocol v1.6

## 1. Scope

- Independent research project.
- Exchanges: Nobitex and Bitpin only.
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
- If an exchange does not provide a trustworthy order-book timestamp, local receive time alone must not be treated as proof of order-book freshness.
- Such snapshots must be marked as "exchange_timestamp_unavailable".
- Sequence numbers or update identifiers may be recorded when available, but they do not independently prove absolute order-book freshness.
- Snapshots without verifiable freshness must be excluded from primary opportunity and performance statistics.
- Unverified snapshots may be retained separately for technical diagnostics.

## 4. Runtime and continuity

- Each job maximum duration: 5 hours 30 minutes.
- Use concurrency groups.
- Chain jobs only after successful completion, with a bounded counter.
- GitHub token permissions: actions: write only where required.
- A successful 48-hour pilot does not guarantee 30-day continuity.
- The repository may be public, but no secrets, tokens, credentials, private keys, or API keys may be committed to repository files or logs.
- Public market-data collection must not require trading credentials.
- GitHub Actions execution limits, interruptions, queue delays, cancellations, and service availability must be monitored and recorded.
- If GitHub Actions cannot maintain reliable collection, Cloudflare Workers may be evaluated as an alternative execution environment.
- Cloudflare must use the same locked sampling rules, timestamps, validity checks, and data formats.
- Moving execution to Cloudflare does not authorize changing exchanges, research methodology, or acceptance criteria.
- If Bitpin's public data feed remains unavailable or unreliable, collection must stop and the issue must be reported.
- No automatic exchange substitution is permitted.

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
- Its signal confirmation value is the second positive snapshot.
- Simulated execution must not occur at the confirmation snapshot.
- Entry execution is evaluated at the first subsequent valid snapshot, representing one sampling-interval execution delay.
- The execution price must be calculated from the available order-book depth at that subsequent snapshot.
- Fees, lot sizes, minimum order rules, and simulated order size must be applied to the simulated execution.
- An opportunity ends after two consecutive valid snapshots with net-zero-or-negative results.
- Invalid snapshots are ignored for consecutive-snapshot counting only while the interval between valid observations does not exceed 30 seconds.
- If the interval between consecutive valid observations exceeds 30 seconds, the opportunity confirmation state must be reset.
- An active opportunity interrupted by such a gap must be marked as "data-gap-censored".
- Data-gap-censored opportunities must not be treated as normally completed opportunities in the primary performance statistics.
- A new opportunity in the same direction requires at least 5 minutes after the previous opportunity ends.
- Each opportunity is counted only once per direction.
- Opportunity calculations must include applicable fees and order-book depth.
- Opportunities must be evaluated using only information available at the time of each snapshot.
- The one-interval execution delay must be applied consistently in all primary results.
- No immediate-execution assumption may be used in the primary performance report.

## 7. Virtual portfolio and balances

- Four independent virtual balances are maintained:
  - IRT/quote balance on Nobitex.
  - USDT balance on Nobitex.
  - IRT/quote balance on Bitpin.
  - USDT balance on Bitpin.
- Each virtual balance starts with $100 equivalent.
- Initial total virtual portfolio value is $400 equivalent.
- Primary simulated order size remains $50 equivalent.
- No transfers, borrowing, or cross-exchange balance sharing are allowed.
- Each simulated trade must pass local balance checks on the relevant exchange.
- Negative balances are prohibited.
- The same balance cannot be counted or committed more than once.
- If a trade cannot be executed because of insufficient local balance, record it as "مسدود به‌خاطر موجودی".
- $25, $100, and $250 simulated order sizes may be included only in a separate capacity analysis.
- Capacity analysis must not alter the primary $50-equivalent experiment.
- Initial balance allocation and all subsequent balance changes must be recorded independently for each exchange and currency.

## 8. USD/IRT conversion

- USD/IRT conversion is based on the median Nobitex USDT/IRT mid-price during the first 24 hours of the 48-hour pilot.
- The pilot start and end timestamps must be recorded in UTC.
- The conversion rate must be calculated only after the first 24-hour pilot period has been completed.
- The calculated conversion rate must then be fixed and recorded as the locked conversion rate before the main 30-day research period begins.
- The fixed conversion rate is used only for initial balance normalization and capacity reporting.
- The fixed conversion rate must not be used to calculate realized toman profit during the main research period.
- Realized toman profit must be calculated from actual simulated IRT cash flows and actual market prices at the relevant execution and valuation times.
- USDT balances used in portfolio valuation must be converted using contemporaneous market prices, not the fixed pilot conversion rate.
- Rial and toman units must be verified and consistently recorded.
- Conversion assumptions, the pilot measurement period, and the fixed conversion rate must be included in the final report.

## 9. Statistical methodology

- Use a 3-day block bootstrap.
- Number of bootstrap replications: B = 10,000.
- Random seed: 20261228.
- Statistical significance level: one-sided alpha = 0.025.
- Report the one-sided 97.5% lower confidence bound for mean net return.
- The primary mean net return is calculated from daily net portfolio returns across all valid UTC days.
- Daily net portfolio return is daily net portfolio P&L divided by the portfolio equity at the beginning of that UTC day.
- Daily net portfolio P&L must include realized results after fees and simulated execution costs.
- Portfolio valuation must include consistent market-based valuation of the four virtual balances.
- A profitable day is a day with positive realized portfolio net P&L.
- A day with no trades has zero daily net return and is not considered profitable.
- Days with no opportunities must remain in the daily return series and must not be removed from the statistical calculations.
- The percentage of profitable days is calculated using all valid UTC days as the denominator.
- Bootstrap resampling must operate on the chronological daily net portfolio return series using 3-day blocks.
- The 30-day experiment provides approximately 10 non-overlapping 3-day blocks.
- This limited number of underlying blocks must be explicitly disclosed in the final report.
- The 10,000 bootstrap replications do not represent 10,000 independent observations.
- Statistical conclusions must acknowledge the limited underlying sample and potential dependence between observations.
- All bootstrap calculations must be reproducible using the locked seed and code.

## 10. Acceptance criteria

All of the following conditions must be satisfied:

- At least 100 independent USDT/IRT opportunities.
- Median net opportunity return >= 0.30%.
- At least 60% of valid UTC days must be profitable.
- One-sided 97.5% lower confidence bound for mean daily net portfolio return must be greater than zero.
- Total net portfolio profit must be greater than zero.

If any required acceptance criterion fails, the experiment does not pass.

- All valid UTC days must be included when calculating the profitable-day percentage.
- Days without opportunities or trades count as non-profitable days.
- The profitable-day percentage must not be calculated using only days with executed trades.
- Only non-censored, valid opportunities may be included in the primary opportunity count and median opportunity return.

## 11. Economic target

- Target net profit over the 30-day main research period: at least 4,000,000 toman.
- The economic target is evaluated separately from statistical acceptance criteria.
- If statistical criteria pass but the economic target is not achieved, the result must be labeled:
  "statistical confirmation without target economic value".
- No increase in simulated capital or order size is allowed to force the economic target to pass.

## 12. Inconclusive and rejection conditions

- The result is inconclusive if the minimum required sample size is not reached.
- The result is inconclusive if data coverage is below 95%.
- The result is inconclusive if fewer than 28 valid UTC days are available.
- The result is inconclusive if fewer than 10,000 valid main snapshots are collected.
- Persistent technical failures that prevent reliable data collection result in an inconclusive experiment.
- If data quality and minimum sample requirements are satisfied but the acceptance criteria fail, the strategy is rejected.
- Technical failure must not be reported as evidence of profitability or unprofitability.

## 13. Testing and data retention

- Implement synthetic known-answer tests before the first data collection.
- Test opportunity start and end transitions.
- Test fee calculations and order-book depth calculations.
- Test balance consistency and prevention of negative balances.
- Test invalid snapshots and data freshness rules.
- Test that no future information is used in past decisions (no lookahead).
- Test retry limits and recovery behavior.
- Add a bootstrap reference test using a small fixed daily-return dataset with a precomputed expected result.
- Add tests for reproducibility of bootstrap results using the locked random seed.
- Add rial-to-toman conversion tests, including verification that the conversion factor is exactly 10.
- Add tests for the GitHub Actions chain counter, including maximum count, successful continuation, failed-job stopping, and prevention of infinite execution.
- Retain raw market data, processed data, execution logs, timestamps, and reports.
- Preserve enough information to reproduce all reported calculations.
- The final report must include data coverage, invalid snapshots, technical failures, opportunity statistics, portfolio results, and statistical tests.

## 14. Protocol lock and change control

- The approved protocol and source-code hashes must be committed before the first data collection.
- The 48-hour pilot is used to assess technical reliability and data quality.
- Interim pilot reports are technical only and must not be used to claim profitability.
- After the pilot, the main 30-day experiment may begin only if technical requirements are satisfied.
- The final report must use the locked protocol and locked analysis code.
- Any change to the protocol, sampling rules, fee assumptions, exchange selection, portfolio rules, or statistical methodology requires explicit user approval.
- Every approved change requires a new protocol version before subsequent data collection.
- No silent changes to the protocol or analysis code are permitted.
