# Stock Dividend Monitor

A data pipeline and dashboard that tracks Nasdaq stocks and flags dividend payers whose short-term price rise is worth several years of dividends.

**[Live dashboard](https://stockdividendmonitor.streamlit.app/)** | Built by Arthur Pritt Ndubi: [LinkedIn](https://www.linkedin.com/in/arthurpritt), [Tableau](https://public.tableau.com/app/profile/arthur.ndubi/vizzes)

## Dashboard

![Dashboard overview](docs/images/dashboard.png)

![Watchlist page](docs/images/watchlist.png)

## The idea

Dividend investors usually hold stocks for income. Sometimes a price rises so quickly that the gain is larger than years of dividends. This project looks for those moments.

It compares each dividend stock's price change over about three months (80 to 95 days) with its annual dividend per share:

| Price gain is at least | Signal |
|---|---|
| 10 years of dividends | Sell stage 3 (20%) |
| 5 years of dividends | Sell stage 2 (30%) |
| 3 years of dividends | Sell stage 1 (30%) |
| Less than 3 years | Hold |

Separately, every stock gets a watchlist status from its price change:

- **SKYROCKET:** up 25% or more
- **DROP:** down 9% or more
- **NORMAL:** anything in between

## How it works

```
Yahoo Finance (prices)          --+
                                  +--> Validate --> Transform --> Supabase --> Streamlit
SEC EDGAR (dividends, earnings) --+
```

- **Extract:** collects data with yfinance, yahooquery and edgartools, retrying failed requests.
- **Validate:** removes zero prices, stops the run if more than 10% are zero, and logs tickers that fail to match.
- **Transform:** calculates price changes, watchlist status, dividend yields and sell signals.
- **Load:** writes the results to PostgreSQL through SQLAlchemy.
- **Display:** shows the watchlist and price movements in Streamlit.

Design decisions are recorded in [docs/adr](docs/adr).

## Tech stack

Python, Pandas, SQLAlchemy, Supabase (PostgreSQL), Streamlit, Plotly

## Run it locally

You need Python 3.11 or later and a PostgreSQL database with the tables defined in `database/models.py`.

```bash
git clone https://github.com/arthur-pritt/stock_dividend_monitor.git
cd stock_dividend_monitor
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

Create a `.env` file in the project root. Never commit it.

```
DB_HOST=
DB_PORT=
DB_NAME=
DB_USER=
DB_PASSWORD=
EDGAR_IDENTITY=Your Name your.email@example.com
```

Start the dashboard:

```bash
streamlit run capital_gain_app.py
```

To load data, install the pipeline packages and run the loader:

```bash
pip install yfinance yahooquery edgartools tenacity pandera pandas-market-calendars rapidfuzz curl_cffi requests
python main.py
```

`main.py` loads the CSV files already in `data/` into the database. It does not yet run the extract and transform steps.

## Next steps

- [ ] Run extract, transform and load as one pipeline
- [ ] Daily snapshots to compare today with yesterday
- [ ] Email or Slack alerts
- [ ] Daily scheduler that runs only after a successful load
- [ ] Tests for the alert rules

## Disclaimer

This is a personal learning and analysis project. It is not financial advice.
