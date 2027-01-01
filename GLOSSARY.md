# FundGraveyard

Measures how past US fund returns change when **Vanished Funds** are counted. All data comes from public SEC filings.

## Language

**Fund**:
One SEC series, known by its series ID. Its name can change, the ID does not.
_Avoid_: Scheme, ticker, portfolio

**Share Class**:
A way to buy the same **Fund** with different fees. It is never counted as a separate **Fund**.
_Avoid_: Fund, plan

**Filing**:
A prospectus sent to the SEC that reports a **Fund**'s yearly returns.
_Avoid_: Report, document

**Vanished Fund**:
A **Fund** that stopped sending **Filings** under its series ID. This alone does not say why, or that the **Fund** closed.
_Avoid_: Dead fund, failed fund

**Status**:
What is known about a **Fund** today: alive, confirmed ended, ID changed, or unknown.
_Avoid_: Outcome, reason

**Confirmed Ended**:
A **Vanished Fund** that its own company listed as terminated in SEC Form N-CEN. It may have merged or returned the money; the form does not say which.
_Avoid_: Closed, liquidated, merged

**ID Changed**:
A **Vanished Fund** whose ticker or exact name continued under another series ID. Likely the same fund, but not proven. The main result counts it as vanished, and a second result counts it as the same **Fund**.
_Avoid_: Renamed

**Dated Fund**:
A **Fund** with a planned end, such as a target-date fund. It is kept out of the main result.
_Avoid_: Maturity fund

**Cohort**:
Every **Fund** that reported a return for the chosen start year.
_Avoid_: Group, batch

**Survivor**:
A **Fund** of the **Cohort** that still sends **Filings** under the same series ID today.
_Avoid_: Winner, good fund

**Survivor Gap**:
The average return of **Survivors** minus the average return of the whole **Cohort** over the same period.
_Avoid_: Survivorship bias percentage, outperformance

**Held Return**:
A reported return that cannot be trusted and is kept out of every average, with a reason.
_Avoid_: Rejected, outlier
