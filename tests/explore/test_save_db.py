import pandas as pd
from etl_pipeline.src.load.save_db import (
    load_stocks
)


def test_load_stocks(monkeypatch):
    testing_stock_prices= pd.DataFrame({
        "ticker":[
            "AAPL",
            "MSFT",
            "NVDA"
        ],
        "recorded_date":pd.to_datetime([
            "2026-07-29",
            "2026-07-29",
            "2026-07-29"
        ]),
        "adj_close":[
            214.50,
            512.30,
            175.80
        ],
        "month":[
            7,
            7,
            7
        ],
        "year":[
            2026,
            2026,
            2026
        ]
    })

    captured_stocks=[]

    class FakeSession:
        def __init__(self, session):
            pass

        def save_stocks(self,stocks):
            captured_stocks.extend(stocks)
            return len(stocks)

    monkeypatch.setattr(
        "load.save_db.get_session",
        lambda: FakeSession()
    )

    monkeypatch.setattr(
        "load.save_db.load_stocks"
    )

    count=load_stocks(testing_stock_prices)
    assert count == 3



