\# Capital Gain Monitor



A data pipeline and dashboard that tracks Nasdaq dividend stocks and flags when a short-term price rise is large enough to be worth cashing out.



\*\*Live dashboard:\*\* \[Streamlit link]

\*\*Author:\*\* Arthur Pritt Ndubi | \[LinkedIn](https://www.linkedin.com/in/arthurpritt) | \[Tableau portfolio](https://public.tableau.com/app/profile/arthur.ndubi/vizzes)



\---



\## The Idea



Dividend investors usually hold stocks for income. Sometimes, though, the price rises so quickly that the gain is worth more than years of dividends. This project looks for those moments.



\*\*Signal:\*\* a stock is flagged when its price gain over the last three months is roughly equal to three years of its dividend payouts. At that point, selling and taking the capital gain is worth considering.



> This is a personal learning and analysis project. It is not financial advice.



\## What It Does



\- Collects daily prices and historical price and dividend data for about 580 Nasdaq tickers.

\- Merges prices and dividends to calculate dividend yields and price movements.

\- Validates the data before it is stored.

\- Saves results to a Supabase (PostgreSQL) database.

\- Applies rules to classify each ticker's status and detect changes from day to day.

\- Shows results in a Streamlit dashboard.



\## Architecture



```

&#x20;yfinance (daily prices) ─┐

&#x20;yahooquery (historical) ─┼─► Extract ─► Validate ─► Transform ─► Supabase (PostgreSQL)

&#x20;SEC EDGAR \[what you use] ┘                                            │

&#x20;                                                                      ▼

&#x20;                                            Rules (status and signal logic)

&#x20;                                                                      │

&#x20;                                                                      ▼

&#x20;                                                          Streamlit dashboard

```



| Stage | Description |

|---|---|

| Extract | Pulls daily prices from yfinance, historical data from yahooquery and \[SEC EDGAR data]. Failed API calls are retried with exponential backoff. |

| Validate | Checks data quality before loading (see below). |

| Transform | Merges prices and dividends, then calculates yields, price changes and the dividend status of each ticker. |

| Load | Writes results to two Supabase tables through SQLAlchemy models. |

| Rules | A separate module holds the business logic that filters the watchlist and compares each ticker with its previous status. |

| Dashboard | A Streamlit app reads the stored results. It does not recompute them. |



\## Data Quality Checks



Each run applies the following checks before data is saved:



\- \*\*Missing values:\*\* handles tickers with no price or dividend on a given day.

\- \*\*Duplicates:\*\* keeps one record per ticker per date.

\- \*\*Valid ranges:\*\* rejects impossible values such as negative prices.

\- \*\*Consistency:\*\* confirms that merged price and dividend data match on ticker and date.

\- \*\*Reconciliation:\*\* compares record counts at each stage to catch rows lost along the way.

\- \*\*Missing tickers report:\*\* lists tickers that did not return data.



\## Database



Results are stored in Supabase (PostgreSQL) and accessed through SQLAlchemy models.



| Table | Contents |

|---|---|

| `StockDailyWatchlist` | Daily watchlist data with `ticker`, `name`, `pct\_change`, `watchlist\_status` and `current\_adjclose`. |

| `DividendYieldGain` | Dividend yield and gain calculations with `dividend\_status`. |



\## Dashboard



The Streamlit app currently has two pages:



\- \*\*Dashboard:\*\* overview of the watchlist, top gainers and losers, and the price change distribution.

\- \*\*Watchlist:\*\* each tracked ticker with its status and price change.



\## Tech Stack



Python, Pandas, SQLAlchemy, Supabase (PostgreSQL), Streamlit, yfinance, yahooquery, SEC EDGAR, AWS Lambda (planned)



\## Project Status



\*\*Working\*\*



\- \[x] ETL pipeline with retries and data validation

\- \[x] Supabase storage

\- \[x] Rules module for status and signal logic

\- \[x] Streamlit dashboard (dashboard and watchlist pages)



\*\*In progress\*\*



\- \[ ] Alerts through \[email or Slack]

\- \[ ] Daily scheduler on AWS Lambda that runs only after the data load succeeds

\- \[ ] Daily snapshots to compare today's results with yesterday's

\- \[ ] Alert date and trend indicators on the dashboard

\- \[ ] Sector and market filters (needs new classification data)



\## Getting Started



\### Requirements



\- Python \[version]

\- A Supabase project

\- \[Any API keys needed]



\### Installation



```bash

git clone \[repository URL]

cd \[repository folder]

python -m venv venv

source venv/bin/activate      # Windows: venv\\Scripts\\activate

pip install -r requirements.txt

```



\### Configuration



Create a `.env` file in the project root. Never commit it.



```

SUPABASE\_URL=your-supabase-url

SUPABASE\_KEY=your-supabase-key

```



\### Run the Pipeline



```bash

python main.py

```



\### Run the Dashboard



```bash

streamlit run \[path to your app file]

```



\## Project Structure



```

\[Replace with your actual folders and files]

├── main.py            # runs the ETL pipeline

├── rules.py           # business logic for status and signals

├── models/            # SQLAlchemy models

├── services/          # database save functions

├── dashboard/         # Streamlit app

├── requirements.txt

└── README.md

```



\## Limitations



\- The signal uses past prices and dividends. It does not predict future performance.

\- Data depends on free sources, which can be delayed, incomplete or change without notice.

\- Trend indicators need several days of stored history before they are meaningful.



\## Roadmap



1\. Read-only data access layer for the alert system

2\. Daily snapshots for day-over-day comparison

3\. Alert engine and notification service

4\. Scheduler that waits for a successful data load

5\. CI/CD and a full code review



\## Disclaimer



This project is for learning and analysis only. Nothing here is investment advice. Do your own research before making any financial decision.

