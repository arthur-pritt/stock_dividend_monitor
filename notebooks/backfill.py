import marimo

__generated_with = "0.19.9"
app = marimo.App(width="medium")


@app.cell
def _():
    import pandas as pd
    from yahooquery import Ticker
    from config.settings import DATA_COLS
    from etl_pipeline.src.schema.ticker_schemas import TICKER_SCHEMA

    return DATA_COLS, Ticker


@app.cell
def _(DATA_COLS, Ticker, df):
    def fetch_raw_data(df):
        df=df[[DATA_COLS['ticker']]]
        tickers=Ticker(df)
        return tickers
    tickers=fetch_raw_data(df)
    print(tickers)
    return


if __name__ == "__main__":
    app.run()
