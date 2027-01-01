# FundGraveyard

**About half of the US funds that filed with the SEC in 2011 no longer file under the same ID, and 44% have no known successor. Looking only at the survivors makes the average return look 0.29 percentage points a year better than it was.**

**[Open the page](https://basicprakhar.github.io/FundGraveyard/)**, pick a year, and see how many of its funds still file.

Today's fund lists only show funds that survived. FundGraveyard loads every yearly return that US mutual funds and ETFs reported to the SEC since late 2010, follows each fund through renames, ID changes and closures, and computes the average twice: for today's survivors only, and for every fund that existed.

History only. Nothing here recommends a fund, and nothing here is investment advice.

## The result

| Start year | Funds that year | Still filing under the same ID | Average return of survivors | Average return of all funds | Gap per year |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2011, over 15 years | 10,054 | 50.5% | 7.34% | 7.05% | **0.29** |
| 2011, over 10 years | 10,054 | 50.5% | 7.68% | 7.28% | **0.41** |
| 2016, over 10 years | 12,116 | 57.4% | 7.99% | 7.76% | **0.23** |

- **Survivors never looked worse.** In all six 10-year periods (starting 2011 to 2016) the gap was between 0.23 and 0.41 points a year.
- **$10,000 spread evenly** over the 2011 funds, and spread again every year, becomes $28,932 by the end of 2025 if only survivors are counted, and $27,768 with all funds.
- **The gap is smaller than the number of missing funds suggests.** About half the IDs are gone, yet the average moves by less than half a point a year.
- **It depends on the kind of fund.** Over 2011 to 2025 it was 0.48 points for leveraged and inverse funds, 0.29 for stock funds, 0.23 for mixed funds, 0.16 for bond funds and 0.00 for money market funds.

Funds with a planned end, such as target-date funds, are left out. Gaps are calculated before rounding. "Funds that year" counts funds that sent a return prospectus. The averages use the 8,495 funds of 2011 that also reported a return for that year.

### What happened to the 2011 funds

| Status | Funds |
| --- | ---: |
| Still filing under the same ID | 5,075 |
| Ended, confirmed by the fund company in SEC Form N-CEN | 1,318 |
| Likely continued under a new ID (same ticker or exact name) | 584 |
| Stopped filing, reason unknown | 3,077 |

The 1,318 confirmed and 3,077 unknown funds are the 4,395 funds (44%) in the headline. That does not mean they closed or failed: many funds are merged into another one.

**How the 584 are counted.** The main result counts them as vanished, because the link is likely but not proven. Following them to their new ID, 409 still file today and 175 have stopped there too. Counted as the same fund, the result barely moves:

| 2011 to 2025 | Survivors | All funds | Gap per year |
| --- | ---: | ---: | ---: |
| A new ID counts as vanished (main result) | 7.34% | 7.05% | **0.29** |
| A new ID counts as the same fund | 7.40% | 7.08% | **0.32** |

The cause is never guessed. Form N-CEN starts in 2018, so almost every fund that vanished before 2017 stays "unknown".

## How it works

```mermaid
flowchart LR
    Z[SEC zip files] --> B[bronze<br>text, exactly as filed]
    B --> N[silver_fund_names<br>SCD Type 2]
    B --> R[silver_reported_returns<br>used, replaced or held]
    R --> A[silver_annual_returns]
    N --> L[gold_fund_life<br>status and type]
    L --> G[gold_survivor_gap]
    A --> G
    A --> W[gold_rolling_returns<br>1, 3, 5, 10 years]
    G --> C{Separate<br>SQL check}
    B --> C
    G --> P[Public page]
```

One Databricks job runs everything in PySpark, plus one SQL task that checks the result.

| Loaded | |
| --- | ---: |
| Zip files | 56 |
| Reported numbers | 16,333,779 |
| Yearly returns among them | 2,109,233 |
| Funds | 27,625 |

Terms such as Vanished Fund, Cohort and Survivor Gap are defined in [GLOSSARY.md](GLOSSARY.md).

## Why the numbers can be trusted

- **Row counts match the source.** Every loaded file is compared with the line count inside its zip, and a rerun loads nothing twice.
- **Every return is accounted for.** Each of the 2,109,233 reported returns ends up used (305,294), replaced by a later filing or held with a reason (34,748). This check found 31 filings in the 2020 file that are missing from the SEC's own list of filings. Their 1,062 returns would have disappeared silently.
- **The result is calculated twice.** A SQL query written separately from the PySpark code recomputes all 120 averages from bronze, and the job fails if one differs. The list of funds with a planned end is the only part it shares.
- **Small examples are calculated by hand** in the unit tests.

## Design choices

- **A fund is an SEC series ID.** Names change, the ID does not. Share classes are not counted as separate funds.
- **No return is made up after a fund vanishes.** Each year averages the funds present in that year, and the years are chained. This is the same as spreading the money evenly again every year.
- **Nothing before 2011.** Older returns exist in the files, but only for funds that had already survived until 2011. Using them would bring back the very bias this project measures.
- **A fund joins a cohort only if it was already filing by the end of that year.** Otherwise it would arrive later and bring only its good history.
- **Names use SCD Type 2 with window functions.** Changes in case or punctuation do not count as a rename.

## Limits

- "Stopped filing" means no return prospectus for 16 months. A fund can stop selling new shares and still exist.
- The last part-year before a fund vanishes is usually never reported, so a bad ending can be missing from both averages.
- Every fund counts the same, whatever its size. Money lost by investors is not measured.
- Fund type comes from Form N-CEN and from words in the name. 7,461 of 27,625 funds stay "unknown", so the results by type cover only part of the funds.
- The `2019q4` N-CEN file is missing, so some funds marked "unknown" may have been confirmed there.
- Averages are simple yearly averages before tax, for the share classes shown in each prospectus.

## Spark performance

Measured on serverless compute, one run each, so treat small differences as noise.

| Change | Before | After | Kept |
| --- | ---: | ---: | --- |
| Unzip several files at a time instead of one by one | 62 s | 13 s | Yes |
| Full bronze load, as a result | 146 s | 81 s | Yes |
| Cluster the 16.3 million numbers by tag | 2 of 2 files read | 2 of 2 files read | No |

The slow part was not Spark but reading zip files one by one on the driver. Clustering could not help: Delta stores the 16.3 million rows in two files of about 100 MB in total, so there is nothing to skip.

## Run it

You need [uv](https://docs.astral.sh/uv/), Java 17, the Databricks CLI and a Databricks workspace. The project was built on Databricks Free Edition.

```bash
uv run pytest                       # unit tests, no Databricks needed
databricks bundle deploy
# upload the zips to the volume, see below
databricks bundle run build
```

The data is not in this repository. Download the zip files in a browser from the SEC pages for [Mutual Fund Prospectus Risk/Return Summary](https://www.sec.gov/data-research/sec-markets-data/mutual-fund-prospectus-riskreturn-summary-data-sets) and [Form N-CEN](https://www.sec.gov/dera/data/form-ncen-data-sets), then copy them to the folders `rr1` and `ncen` of the volume `workspace.fundgraveyard.raw`.

| Folder | Contents |
| --- | --- |
| `src` | The job steps: bronze, silver, gold and the SQL check |
| `src/fundgraveyard` | The PySpark logic |
| `docs` | The public page, served by GitHub Pages |
| `resources` | Databricks job, schema and volume |
| `tests` | Unit tests |

Source: U.S. Securities and Exchange Commission. This project is not affiliated with the SEC.
