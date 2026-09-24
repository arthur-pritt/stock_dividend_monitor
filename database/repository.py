from sqlalchemy.orm import Session 
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import(
    select,
    func
)

from database.models import(
    Stock,
    DailyStockPrice,
    Historical90DaysData,
    Dividend,
    Earnings,
    DividendCompanies,
    DividendYieldGain,
    NonDividendCompanies,
    StockDailyWatchlist,
    StockDailyFlat,
    StockDailySegmented,
    DailySnapshotActionSignal,
    DailySnapshotWatchlist
)

class StockRepository:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, stock:Stock)-> None:
        """
        Adding a single stock object to the current sesison.
        Note: This method does not commit the transaction
        """

        self.session.add(stock)

    def save_many(self, records:list[dict], batch_size:int=2000)-> int:
        """
        Executes idempotent PostgreSQL bulk upserts in batches using dict records.
        Returns total number of rows processed."""
        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt= insert(Stock).values(chunk)

            #2. AddING Persistance behaviour (Upsert on Primary Key 'ticker')
            upsert_stmt = stmt.on_conflict_do_nothing(
                index_elements=['ticker'], #primary key or unique constraint
        
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed += (result.rowcount or len(chunk))
        return total_processed

    def get_by_ticker(self, ticker:str)-> Stock | None:
        """
        Retrieve a single stock by its primary key ticker
        """

        return self.session.get(
            Stock,
            ticker
        )
    def get_all(self)-> list[Stock]:
        """
        Retrieve all stock objects."""

        statement = select(Stock)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a Stock exists."""

        return self.get_by_ticker(ticker) is not None 

    def count(self) -> int:
        """
        Return the total number of stocks.
        """

        statement = select(func.count()).select_from(Stock)

        return self.session.scalar(statement) or 0

    def delete(self, ticker:str)-> None:
        """
        Delete a Stock by ticker string. Return True if deleted, false if ticker was not found
        """

        stock = self.get_by_ticker(ticker)
        if stock:
            self.session.delete(stock)
            return True 
        return False

class DailyStockPriceRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, dailystockprice:DailyStockPrice)-> None:
        """
        Adding a single stock price object to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(dailystockprice)

    def save_many(self, records:list[dict], batch_size:int=2000)-> int:
        """
        Executes idempotent PostgreSQL bulk upserts in batches using dict records.
        Returns total number of rows processed."""

        if not records:
            return 0
        
        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt= insert(DailyStockPrice).values(chunk)

            #2. Adding Persistance behaviour (Upsert on Primary Key 'ticker')
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker','recorded_date'], #primary key or unique  constraint
                set_={
                    'adj_close': stmt.excluded.adj_close
                }
            )

            #Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))


        return total_processed
    
    def get_by_ticker(self, ticker:str, recorded_date)->None:

        return self.session.get(
            DailyStockPrice,
            (
                ticker,
                recorded_date
            )
            
        )

    def get_all(self)-> list[DailyStockPrice]:
        """
        Retrieve  all stock price objects.
        """

        statement = select(DailyStockPrice)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a stock price exists.
        """

        return self.get_by_ticker(ticker) is not None

    def count(self)-> int:
        """
        Return the total number of stock prices.
        """

        statement = select(func.count()).select_from(DailyStockPrice)
        return self.session.scalar(statement) or 0

    def delete(self, dailystockprice:DailyStockPrice)->None:
        """
        Delete the stock price object
        """
        self.session.delete(dailystockprice)

class Historical90DaysDataRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, historical90daysdata:Historical90DaysData)-> None:

        """
        Adding a single historical data object to the current session.
        Note: This method does not commit the transaction.
        """
        self.session.add(historical90daysdata)

    def save_many(self, records:list[Historical90DaysData], batch_size:int=2000)-> int:
        """
        Adding multiple historical  data objects to the current session.
        Note: This method does not commit the transaction.
        """
        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt= insert(Historical90DaysData).values(chunk)

            #2. Adding Persistence behaviour (Upsert on Primary key "ticker")
            upsert_stmt =stmt.on_conflict_do_update(
                index_elements=['ticker', 'recorded_date'],
                set_={
                    'adjclose': stmt.excluded.adjclose,
                    'open':stmt.excluded.open,
                    'high': stmt.excluded.high,
                    'low': stmt.excluded.low,
                    'close':stmt.excluded.close,
                    'volume': stmt.excluded.volume,
                    'actual_days': stmt.excluded.actual_days,
                    'coverage_pct': stmt.excluded.coverage_pct,
                    'is_flagged': stmt.excluded.is_flagged
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))

        return total_processed


    def get_by_ticker(self, ticker:str, recorded_date)-> None:
        return self.session.get(
            Historical90DaysData,
            (
                ticker,
                recorded_date
            )
            
        )

    def get_all(self)-> list[Historical90DaysData]:
        """
        Retrieve all the historical data.
        """

        statement = select(Historical90DaysData)
        return list(self.session.execute(
            statement 

        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a stock historical data if it exists."""

        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """
        return the total number of historical data prices.
        """

        statement = select(func.count()).select_from(Historical90DaysData)
        return self.session.scalar(statement) or 0

    def delete(self, historical90daysdata:Historical90DaysData)->None:
        """
        Delete the historical 90 days data object.
        """

        self.session.delete(historical90daysdata)


class DividendRepo:
    def __init__(self, session:Session):
        self.session = session

    def save(self, dividend:Dividend)-> None:
        """
        Adding a single dividend object to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(dividend)

    def save_many(self, records:list[dict], batch_size:int=2000)-> int:
        """
        Adding multple stock dividend objects to the current session.
        Note: Method does not commit the transaction
        ."""

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt= insert(Dividend).values(chunk)

            #2. Adding Persistence behaviour (Upsert on Primary Key "ticker")
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker','quarter','year'], #Primary key or unique constraint
                set_={
                    'cik': stmt.excluded.cik,
                    'dividend_per_share': stmt.excluded.dividend_per_share,
                    'raw_payout':stmt.excluded.raw_payout

                }
            )

            #Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))

        return total_processed

    def get_by_ticker(self, ticker:str, quarter, year)-> None:

        return self.session.get(
            Dividend,
            ticker,
            quarter,
            year
            
        )

    def get_all(self)-> list[Dividend]:
        """
        Retrieve all dividend objects.
        """

        statement = select(Dividend)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether  a dividend stock exists.
        """

        return self.get_by_ticker(ticker) is not None

    def count(self)-> int: 
        """
        Return the total number of dividend paying stocks.
        """

        statement = select(func.count()).select_from(Dividend)
        return self.session.scalar(statement) or 0

    def delete(self, dividend:Dividend)->None:
        """
        Delete a dividend stock object."""

        self.session.delete(dividend)

class EarningsRepo:
    def __init__(self, session: Session):
        self.session = session 

    def save(self, earnings:Earnings)-> None:
        """
        Adding a single earnning object to the current session.
        Note: This method does not commit the transaction."""

        self.session.add(earnings)

    def save_many(self, records:list[dict], batch_size:int=2000)-> int:
        """
        Addning multiple stock earning price objects to the current session.
        Note: This method does not commit the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt = insert(Earnings).values(chunk)

            #2. Adding Persistence behaviour(Upsert on Primary Key "ticker")
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'quarter', 'year'], #Primary key or unique constraint
                set_={
                    'cik':stmt.excluded.cik,
                    'earnings_pershare': stmt.excluded.earnings_pershare

                }
            )

            #3.Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))

        return total_processed

    def get_by_ticker(self, ticker:str, quarter, year)-> None:
        return self.session.get(
            Earnings,
            ticker,
            quarter,
            year
        )
    def get_all(self)-> list[Earnings]:
        """
        Retrieve all earning price objects.
        """

        statement = select(Earnings)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a stock price exists.
        """
        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """"
        Return the total number of stock prices.
        """

        statement =select(func.now()).select_from(Earnings)
        return self.session.scalar(statement) or 0

    def delete(self, earnings:Earnings)-> None:
        """
        Delete the earning price object.
        """

        self.session.delete(earnings)

class StockDailyFlatRepo():
    def __init__(self, session: Session):
        self.session = session 

    def save(self,stockdailyflat:StockDailyFlat)-> None:
        """
        Adding a single stock daily flat object to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(stockdailyflat)

    def save_many(self, records:list[StockDailyFlat], batch_size:int=2000)-> int:
        """
        Adding multiple stock daily flat objects to the current session.
        Note: This method does not commit the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1: Build PostgreSQL insert statement
            stmt = insert(StockDailyFlat).values(chunk)

            #2: Adding Persistence behaviour (Upsert on Primary key "ticker")
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker','recorded_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap': stmt.excluded.market_cap,
                    'adj_close':stmt.excluded.adj_close,
                    'dividend_per_share':stmt.excluded.dividend_per_share,
                    'earnings_pershare':stmt.excluded.earnings_pershare,
                    'raw_payout':stmt.excluded.raw_payout,
                    'frequency':stmt.excluded.frequency,
                    'quarter':stmt.excluded.quarter,
                    'year':stmt.excluded.year
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))
        return total_processed

    def  get_by_ticker(self, id)-> None:
        return self.session.get(
            StockDailyFlat,
                id
        )

    def get_all(self)-> list[StockDailyFlat]:
        """"
        Retrieve all the stock daily flat data"""

        statement = select(StockDailyFlat)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether the complete stock data if it exists."""
        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """
        Return the total number of stock daily price data.
        """

        statement = select(func.count()).select_from(StockDailyFlat)
        return self.session.scalar(statement) or 0

    def delete(self, stockdailyflat:StockDailyFlat)->None:
        """
        Delete all the stock data table.
        """

        self.session.delete(stockdailyflat)

class StockDailySegmentedRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, stockdailysegmented:StockDailySegmented)-> None:
        """
        Adding a single segmented stock data object to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(stockdailysegmented)

    def save_many(self, records:list[StockDailySegmented], batch_size:int=2000)-> int:
        """
        Adding multiple segmented stock data objects to the current session.
        Note: This method does not commit the transaction."""

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL instert statement
            stmt = insert(StockDailySegmented).values(chunk)

            #2. Adding Persistence behaviour(Upsert on primary key)
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'recorded_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap': stmt.excluded.market_cap,
                    'adj_close': stmt.excluded.adj_close,
                    'dividend_per_share': stmt.excluded.dividend_per_share,
                    'raw_payout': stmt.excluded.raw_payout,
                    'earnings_pershare':stmt.excluded.earnings_pershare,
                    'dividend_status': stmt.excluded.dividend_status,
                    'frequency': stmt.excluded.frequency, 
                    'quarter': stmt.excluded.quarter,
                    'year': stmt.excluded.year
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))
        return total_processed

    def get_by_ticker(self, id)->None:

        return self.session.get(
            StockDailySegmented,
            id
        )


    def get_all(self)-> list[StockDailySegmented]:
        """
        Retrieve all the segmented stock data.
        """

        statement = select(StockDailySegmented)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a segmented stock exists.
        """

        return self.get_by_ticker(ticker) is not None 
    
    def count(self)-> int:
        """
        Return the total number of stocks."""

        statement= select(func.count()).select_from(StockDailySegmented)

        return self.session.scalar(statement) or 0


    def delete(self, stockdailysegmented:StockDailySegmented)-> None:
        """
        Delete  a stock daily segmented object.
        """
        self.session.delete(stockdailysegmented)

class StockDailyWatchlistRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, stockdailywatchlist: StockDailyWatchlist)-> None:
        """
        Adding a single stock watchlist object to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(stockdailywatchlist)

    def save_many(self, records:list[StockDailyWatchlist], batch_size:int=2000)-> int:
        """
        Adding multiple stock watchlist object to the current session.
        Note: This method does not commit the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt = insert(StockDailyWatchlist).values(chunk)

            #2. Adding Persistence behaviour
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'latest_date'],
                set_={
                    'name':stmt.excluded.name,
                    'market_cap':stmt.excluded.market_cap,
                    'current_adjclose': stmt.excluded.current_adjclose,
                    'baseline_date': stmt.excluded.baseline_date,
                    'historical_adjclose' :stmt.excluded.historical_adjclose,
                    'price_diff': stmt.excluded.price_diff,
                    'pct_change': stmt.excluded.pct_change,
                    'watchlist_status': stmt.excluded.watchlist_status,
                    'dividend_per_share': stmt.excluded.dividend_per_share,
                    'earnings_pershare' : stmt.excluded.earnings_pershare,
                    'raw_payout': stmt.excluded.raw_payout,
                    'actual_days': stmt.excluded.actual_days
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))
        return total_processed

    def get_by_ticker(self, ticker:str, latest_date)-> None:
        return self.session.get(
            StockDailyWatchlist,
            ticker,
            latest_date)

    def get_all(self)-> list[StockDailyWatchlist]:
        """
        Retrieve all the stock watchlist."""

        statement= select(StockDailyWatchlist)
        return list(self.session.execute(
            statement
        ).scalars().all())
    
    def exists(self, ticker:str)-> bool:
        """
        Checks whether a stock watchlist exists.
        """

        return self.get_by_ticker(ticker) is not None

    def count(self)-> int:
        """
        Return the total number of stocks.
        """

        statement = select(func.count()).select_from(StockDailyWatchlist)
        return self.session.scalar(statement) or 0

    def delete(self, stockdailywatchlist:StockDailyWatchlist)-> None:
        """
        Delete a stock object.
        """

        self.session.delete(StockDailyWatchlist)


class DividendYieldGainRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, dividendyieldgain:DividendYieldGain)-> None:
        """
        Adding a single dividend yield object to the seesion.
        Note: This method does not commit the transaction."""

        self.session.add(dividendyieldgain)

    def save_many(self, records:list[DividendYieldGain], batch_size:int=2000)-> int:
        """
        Adding multiple dividend yield object to the session.
        Note: This method does not commit the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i  + batch_size]

            #1. Build PostgreSQL insert statement
            stmt = insert(DividendYieldGain).values(chunk)

            #2. Adding Persistence behaviour
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'latest_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap': stmt.excluded.market_cap,
                    'historical_adjclose':stmt.excluded.historical_adjclose,
                    'dividend_per_share': stmt.excluded.dividend_per_share,
                    'dividend_status': stmt.excluded.dividend_status,
                    'raw_payout': stmt.excluded.raw_payout,
                    'dividend_yield_pct': stmt.excluded.dividend_yield_pct,
                    'actual_days': stmt.excluded.actual_days,
                    'price_diff': stmt.excluded.price_diff,
                    'pct_change': stmt.excluded.pct_change,
                    'quarter': stmt.excluded.quarter,
                    'frequency': stmt.excluded.frequency,
                    'watchlist_status': stmt.excluded.watchlist_status,
                    'three_year_gain': stmt.excluded.three_year_gain,
                    'five_year_gain': stmt.excluded.five_year_gain,
                    'ten_year_gain': stmt.excluded.ten_year_gain,
                    'three_year_gain_pct':stmt.excluded.three_year_gain_pct,
                    'five_year_gain_pct': stmt.excluded.five_year_gain_pct,
                    'ten_year_gain_pct': stmt.excluded.ten_year_gain_pct,
                    'action_signal': stmt.excluded.action_signal
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))
        return total_processed


    def get_by_ticker(self, ticker:str)->None:

        return self.session.get(
            DividendYieldGain,
            ticker
        )

    def get_all(self)-> list[DividendYieldGain]:
        """
        Retrieve all the dividend yield objects."""

        statement = select(DividendYieldGain)
        return list(self.session.execute(
            statement
        ).scalars().all())
    

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a stock exists.
        """

        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """
        Return the total number of stocks.
        """

        statement = select(func.count()).select_from(DividendYieldGain)
        return self.session.scalar(statement) or 0

    def delete(self, dividendyieldgain:DividendYieldGain)-> None:
        """
        Delete a dividend yield gain object."""
        self.session.delete(dividendyieldgain)

class DividendCompaniesRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, dividendcompany:DividendCompanies)-> None:
        """
        Adding a single dividend object to the current session
        Note: Method does not commit the transaction."""

        self.session.add(dividendcompany)

    def save_many(self, records:list[DividendCompanies], batch_size:int=2000)-> int:
        """
        Adding multiple dividend object to the current session
        Note: Method does not commit the transaction."""

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt = insert(DividendCompanies).values(chunk)

            #2: Adding Persistence behaviour(Upsert on primary key)
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'recorded_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap': stmt.excluded.market_cap,
                    'adj_close': stmt.excluded.adj_close,
                    'dividend_per_share': stmt.excluded.dividend_per_share,
                    'dividend_status': stmt.excluded.dividend_status,
                    'earnings_pershare': stmt.excluded.earnings_pershare,
                    'raw_payout' : stmt.excluded.raw_payout,
                    'frequency': stmt.excluded.frequency,
                    'quarter':stmt.excluded.quarter,
                    'year': stmt.excluded.year
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))
        return total_processed


    def get_by_ticker(self, ticker:str, recorded_date)-> None:
        return self.session.get(
            DividendCompanies,
            ticker,
            recorded_date
        )

    def get_all(self)-> list[DividendCompanies]:
        """"
        Retrieve all the dividend objects.
        """

        statement = select(DividendCompanies)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a dividend stock companies exists.
        """
        return self.get_by_ticker(ticker) is not None 
    
    def count(self)-> int:
        """
        Return the total number dividend companies.
        """

        statement = select(func.count()).select_from(DividendCompanies)
        return self.session.scalar(statement) or 0

    def delete(self, dividendcompany:DividendCompanies)-> None:
        """
        Delete a dividend companies.
        """

        self.session.delete(dividendcompany)

class NonDividendCompaniesRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, nondividendcompany:NonDividendCompanies)-> None:
        """
        Adding a single non dividend company to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(nondividendcompany)

    def save_many(self, records:list[NonDividendCompanies], batch_size:int=2000)-> int:
        """
        Adding multiple non dividend companies to the current session.
        Note: This method does not commit the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt = insert(NonDividendCompanies).values(chunk)

            #2. Adding Persistence behaviour (Upsert on Primary key)
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'recorded_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap':stmt.excluded.market_cap,
                    'adj_close':stmt.excluded.adj_close,
                    'earnings_pershare':stmt.excluded.earnings_pershare,
                    'quarter':stmt.excluded.quarter,
                    'dividend_status':stmt.excluded.dividend_status,
                    'year':stmt.excluded.year
                }
            )

            #3. Execute builk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))
        return total_processed

    def get_by_ticker(self, ticker:str, recorded_date)-> None:
        return self.session.get(
            NonDividendCompanies,
            ticker,
            recorded_date
        )

    def get_all(self)-> list[NonDividendCompanies]:
        """
        Retrieve all non dividend companies objects.
        """

        statement = select(NonDividendCompanies)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a non dividend company exists.
        """
        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """
        Return the total number of non dividend companies.
        """

        statement = select(func.count()).select_from(NonDividendCompanies)
        return self.session.scalar(statement) or 0

    def delete(self, nondividendcompany:NonDividendCompanies)-> None:
        """
        Delete a nondividend companies object.
        """

        self.session.delete(nondividendcompany)


class DailySnapshotWatchlistRepo:
    def __inti__(self, session:Session):
        self.session = session 

    def save(self, dailysnapshotwatchlist: DailySnapshotWatchlist)-> None:
        """
        Adding a single stock watchlist snapshot objects to the current session.
        Note: This method does not commit the transaction.
        """

        self.session.add(dailysnapshotwatchlist)


    def save_many(self, records: list[DailySnapshotWatchlist], batch_size:int=2000)-> int:
        """
        Adding multiple stock watchlist snapshot to the current session.
        Note: This method does not commit to the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            stmt = insert(DailySnapshotWatchlist).values(chunk)
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'latest_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap':stmt.excluded.market_cap,
                    'current_adjclose': stmt.excluded.current_adjclose,
                    'baseline_date':stmt.excluded.baseline_date,
                    'historical_adjclose':stmt.excluded.historical_adjclose,
                    'price_diff':stmt.excluded.price_diff,
                    'pct_change':stmt.excluded.pct_change,
                    'watchlist-status':stmt.excluded.watchlist_status,
                    'dividend_per_share':stmt.excluded.dividend_per_share,
                    'earnings_pershare':stmt.excluded.earnings_pershare,
                    'raw_payout':stmt.exclued.raw_payout,
                    'actual_days':stmt.excluded.actual_days 
                }
            )

            result  = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))

        return total_processed

    def get_by_ticker(self, ticker:str, latest_date)-> None:
        return self.session.get(
            DailySnapshotWatchlist,
            ticker, 
            latest_date 
        )

    def get_all(self)-> list[DailySnapshotWatchlist]:

        """
        Retrieve all the daily snapshot watchlist."""

        statement= select(DailySnapshotWatchlist)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a watchlist snapshot exists.
        """

        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """
        Return the total number of stocks.
        """

        statement = select(func.count()).select_from(DailySnapshotWatchlist)
        return self.session.scalar(statement) or 0

    def delete(self, dailysnapshotwatchlist:DailySnapshotWatchlist)-> None:
        """
        Delete a watchlist snapshot object.
        """

        self.session.delete(DailySnapshotWatchlist)

class DailySnapshotActionSignalRepo:
    def __init__(self, session:Session):
        self.session = session 

    def save(self, actionsignal:DailySnapshotActionSignal)-> None:
        """
        Adding a single action signal object to the current sesison.
        Note: This method does not commit the transaction.
        """

        self.session.add(actionsignal)

    def save_many(self, records:list[DailySnapshotActionSignal], batch_size:int=2000)-> int:
        """
        Adding multiple action signal object to the current session.
        Note: This method does not commit the transaction.
        """

        if not records:
            return 0

        total_processed = 0
        #Chunk records to prevent large SQL payload limits
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]

            #1. Build PostgreSQL insert statement
            stmt = insert(DailySnapshotActionSignal).values(chunk)

            #2. Adding Persistence Behavior
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'latest_date'],
                set_={
                    'name': stmt.excluded.name,
                    'market_cap': stmt.excluded.market_cap,
                    'historical_adjclose':stmt.excluded.historical_adjclose,
                    'dividend_per_share':stmt.excluded.dividend_per_share,
                    'dividend_status':stmt.excluded.dividend_status,
                    'raw_payout':stmt.excluded.raw_payout,
                    'dividend_yield_pct': stmt.excluded.dividend_yield_pct,
                    'actual_days':stmt.excluded.actual_days,
                    'price_diff':stmt.excluded.price_diff,
                    'pct_change':stmt.excluded.pct_change,
                    'quarter':stmt.excluded.quarter,
                    'frequency': stmt.excluded.frequency,
                    'watchlist_status': stmt.excluded.watchlist_status,
                    'three_year_gain': stmt.excluded.three_year_gain,
                    'five_year_gain': stmt.excluded.five_year_gain,
                    'ten_year_gain':stmt.excluded.ten_year_gain,
                    'action_signal':stmt.excluded.action_signal
                }
            )

            #3. Execute bulk statement
            result = self.session.execute(upsert_stmt)
            total_processed +=(result.rowcount or len(chunk))

        return total_processed

    def get_by_ticker(self, ticker:str)-> None:

        return self.session.get(
            DailySnapshotActionSignal, 
            ticker 
        )

    def get_all(self)-> list[DailySnapshotActionSignal]:
        """
        Retrieve all the dividend yield objects.
        """

        statement = select(DailySnapshotActionSignal)
        return list(self.session.execute(
            statement
        ).scalars().all())

    def exists(self, ticker:str)-> bool:
        """
        Checks whether a stock exists.
        """

        return self.get_by_ticker(ticker) is not None 

    def count(self)-> int:
        """
        Return the total number of stocks.
        """

        statement = select(func.count()).select_from(DailySnapshotActionSignal)
        return self.session.scalar(statement) or 0

    def delete(self, action_signal:DailySnapshotActionSignal)-> None:
        """
        Delete an action signal object.
        """
        self.session.delete(action_signal)
        
    

  

    
        





    


        

    

