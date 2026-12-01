import marimo

__generated_with = "0.19.9"
app = marimo.App(width="medium")


@app.cell
def _():
    import pandas_market_calendars as mcal
    import pandas as pd
    from datetime import datetime as dt,timezone 
    from zoneinfo import ZoneInfo

    return mcal, pd


@app.cell
def _(mcal, pd):
    #Configure/setting/attaching(Making the time, timezone aware) Method doing the transformation
    nyc_dt_aware = pd.Timestamp.now(tz='America/New_York')

    #reference date
    reference_date=nyc_dt_aware
    #print(reference_date)

    #create the NYSE calendar object
    nyse=mcal.get_calendar('NYSE')

    attempt = 0
    max_attempts =10
    market_close_found= False 
    candidate_date = None
    while market_close_found== False:
        #Safety Limits
        attempt += 1
        if attempt > max_attempts:
            raise RuntimeError(f"CRITICAL: Failed to find a valid trading day after 10 attempts. ")


        #Getting the NYSE calendar schedule
        #date() to pass a clean "Calendar Page" instead of a "Clock Time"
        schedule=nyse.schedule(start_date=reference_date.date(), end_date=reference_date.date())

        #reseting the index to get the date column
        schedule=schedule.reset_index()
        schedule=schedule.rename(columns={'index':'date'})

        #Holiday check
        if schedule.empty:
            reference_date=reference_date - pd.Timedelta(days=1) #Go back 1 day
            continue           #RESTART: Jump back to the top of the loop

        #Time check
        actual_market_close= schedule['market_close'].iloc[0]

        # Check if we are still looking at "Today" and compare current time
        is_today = reference_date.date() == nyc_dt_aware.date()

        if is_today and (nyc_dt_aware < actual_market_close):
            reference_date -= pd.Timedelta(days=1)
            continue

        market_close_found= True
        candidate_date = schedule.copy()
        print(type(candidate_date))
        candidate_date=candidate_date[['date','market_open','market_close']]
        print(type(candidate_date))

    attempts = 0
    maxi_attempts= 14
    valid_days= 0
    max_days= 2
    valid_dates=[]
    invalid_streak= 0
    valid_days_found= False 
    curr_date=reference_date

    while valid_days < max_days:

        attempts += 1

        #For the very first day
        if valid_days ==0 and candidate_date.empty is not None:
            #Counts valid days
            valid_dates.append({
                'date':candidate_date['date'].iloc[0].date(),
                'market_close':candidate_date['market_close'].iloc[0].time()
                })
            valid_days += 1
            invalid_streak = 0
            curr_date -= pd.Timedelta(days=1)
            continue
        #Fetching Next candidate date
        schedule=nyse.schedule(start_date=curr_date.date(),end_date=curr_date.date())
        candidate_date= schedule.reset_index()
        candidate_date=candidate_date.rename(columns={'index':'date'})

        if not candidate_date.empty:
            valid_dates.append({
                'date':candidate_date['date'].iloc[0],
                'market_close':candidate_date['market_close'].iloc[0]
                })
            valid_days += 1
            invalid_streak = 0
        else:
            #Invalid day(Holiday/Weekend)
            invalid_streak += 1


        if invalid_streak>maxi_attempts:
            raise RuntimeError(f"CRITICAL: {invalid_streak} consecutive invalid days. Something is wrong with data or calendar")   

        curr_date=curr_date - pd.Timedelta(days=1)

        #valid_days_found= True 
        valid_dates=valid_dates

    #getting the closing time
    print(f"{valid_dates}")
    print(type(valid_dates))
    print(valid_days)
    return


@app.cell
def _():
    import requests_cache
    from requests_ratelimiter import LimiterSession
    import yfinance as yf
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    from fake_useragent import UserAgent


    return (
        HTTPAdapter,
        LimiterSession,
        Retry,
        UserAgent,
        requests,
        requests_cache,
    )


@app.cell
def _(
    HTTPAdapter,
    LimiterSession,
    Retry,
    UserAgent,
    logger,
    random,
    requests,
    requests_cache,
    time,
):
    #Create a user agent that loads real browser
    class RotatingSession(LimiterSession):
        """Custom session combining rate limiting + automatic user agent rotation + retry + catching"""

        def __init__(self,
                     per_second=2,
                     per_minute=60,
                     burst=8,
                     total_retries:int = 5,
                     backoff_factor: float =1.5,
                     cache_name: str = "yahoo_cache",
                     expire_after: int = 300,
                     **kwargs):
            super().__init__(
                per_second=per_second,
                per_minute=per_minute, 
                burst=burst,
                per_host=True, 
                **kwargs
            )
            #Local catching
            self.cache_name= cache_name
            requests_cache.install_cache(
                cache_name=cache_name,
                backend="sqlite",
                expire_after= expire_after, 
                allowable_methods=['GET']
            )
            #Save retry settings
            self.total_retries= total_retries
            self.backoff_factor=backoff_factor

            #Creating usergaent object once. 
            self.ua=UserAgent()

            #Default safe headers
            self.headers.update({
                'Accept':'text/html,application/xhtml+xml,application/json,*/*',
                'Accept-Language':'en-US,en;q=0.9',
                'Referer': 'https://finance.yahoo.com/',   

            })
            #setting up retry strategy
            self._setup_retry(total_retries,backoff_factor)

        def _setup_retry(self,total_retries, backoff_factor):
            """Configure/implement retry strategy."""
            retry_strategy=Retry(
                total=self.total_retries, 
                backoff_factor=self.backoff_factor,
                status_forcelist=[429, 500, 502, 504], 
                allowed_methods=["GET","POST", "HEAD", "OPTIONS"], 
                raise_on_status=False
            )

            #Creating adapter with retry
            retry_adapter= HTTPAdapter(max_retries=retry_strategy)

            #Mounting the adapter to the active ratelimiter
            self.mount("http://", retry_adapter)
            self.mount("https://", retry_adapter)

        def request(self, method, url, **kwargs):
            """Runs before every request(get, post, etc)"""
            try:

                #Rotates User- agent automatically
                self.headers['User-Agent']=self.ua.random
                #time delay
                time.sleep(random.uniform(0.4, 1.2))

                #Other features

                response=super().request(method, url, **kwargs)
                #Raise error for bad status
                if response.raise_for_status==429:
                    print(f"⚠️ Rate limit hit on {url}. Waiting longer...")
                    time.sleep(10)


                return response
            except requests.exceptions.HTTPError as e:
                logger.error(f"HTTP Error {e.response.status_code} for {url}")
                raise
            except requests.exceptions.Timeout:
                print(f"TIMEOUT ON {url}")
                raise 
            except requests.exceptions.ConnectionError:
                print(f"CONNECTION error on {url}")
                raise 
            except Exception as e:
                print(f"Unexpected error on {url}: {e}")
                raise 

                return super().request(method, url, **kwargs)
    #Creating  session

    session=RotatingSession(
        per_second=1, 
        per_minute=80,
        burst=8, 
        total_retries=5, 
        back_factor=1.5,
        expire_after=3600,
        cache_name="yahoo_cache"

    )
    return


@app.cell
def _():
    from datetime import date, datetime
    from dateutil.relativedelta import relativedelta
    from calendar import monthrange

    return date, monthrange


@app.cell
def _(date):
    def get_quarter(current_date=None):
        current_date= current_date or date.today() #today's date
        current_month= current_date.month - 1
        current_quarter= (current_month//3) + 1
        return current_quarter 
    quarter= get_quarter(date(2026,5,24))
    print(quarter)
    return (quarter,)


@app.cell
def _(date):
    def last_quarter(current_date=None):
        current_date = current_date or date.today()
        current_month = current_date.month - 1
        current_quarter = (current_month//3) + 1
        Last_quarters= current_quarter - 1
        return Last_quarters
    Last_q=last_quarter(date(2026, 6, 24))
    print(Last_q)
    return


@app.cell
def _(d, date, end_month, monthrange, quarter, quarter_period, year):
    def get_recent_quarter(last_q=None):
        current_date =date.today()
        current_quarter=(current_date.month-1//3) + 1
        current_year= current_date.year
        _, last_day=monthrange(d.year,)
        quarter_year = [quarter, year]

        current_quarter= quarter_year[0]
        current_year= quarter_year[1]

        #conversion

        _, last_day= monthrange(year, end_month)
        start_month = (current_quarter*3)-2
        end_month = current_quarter*3
        start_day= 1
        last_day 
        current_year
        start_date=date(current_year, start_month,start_day)
        end_date=date(current_year,end_month,last_day)
        quarter_period[start_date,end_date]

        if last_q is None:
            return quarter_period
        if current_year < last_q[1]:
            raise ValueError(f"This is anomaly. Current year can't be less than the last year.")
        if current_year > last_q[1]:
            return quarter_period
        if current_year == last_q[1]:
            if last_q[0] >current_quarter:
                raise ValueError(f" This is anomaly. Last quarter can't be greater than the current quarter.")
            elif current_quarter > last_q[0]:
                return quarter_period
            else:
                return last_q

    quarters=get_recent_quarter(None)
    print(quarters)
    return


@app.cell
def _():
    from edgar import Company
    import os
    from dotenv import load_dotenv
    import pandas as pd
    from edgar import set_identity
    from edgar.xbrl.standardization import(
    get_default_mapper,
    get_default_store,
    StandardConcept,
    StandardizationCache
    )

    #Name and email as required by the SEC(REMEMBER TO HIDE IT & research on THESE: Tip: You can also set the EDGAR_IDENTITY environment variable to avoid doing this in every script.)
    load_dotenv()
    set_identity(os.environ.get("EDGAR_IDENTITY"))
    return Company, pd


@app.cell
def _(Company):
    tickers=['AAPL','MSFT', 'GOOG']

    cik_number= []
    target_tag ="us-gaap:CommonStockDividendsPerShareDeclared"
    for ticker in tickers:
        try:
            company=Company(ticker)
            cik_number.append({
                'ticker' : ticker, 
                'name':company.name, 
                'cik':company.cik,
                'dividend':company.get_facts().time_series(target_tag)})
            print(f"Found {ticker}: {company.get_facts().time_series(target_tag)}")
        except Exception as e:
            print(f" Error with {ticker}: {e}")
    return


@app.cell
def _(Company, pd):
    def get_dividend():
        get_tickers = ["AAPL","MSFT", "NVDA", "GOOG"]
        target_tag = "us-gaap:CommonStockDividendsPerShareDeclared"
        all_dfs = []

        for ticker in get_tickers:
            try:
                company = Company(ticker)
                filing= company.get_filings(form="10-K")[0]
                xbrl = filing.xbrl()
                company_df = (xbrl.query()
                             .by_statement_type("StatementOfEquity")
                             .by_concept(target_tag)
                             .by_dimension(None)
                             .to_dataframe('value', 'period_start','period_end', 'fiscal_period', 'fiscal_year'))
                company_df['ticker']=ticker
                all_dfs.append(company_df)
                print(f"Found {ticker}")
            except Exception as e:
                print(f"No data for {ticker}: {e}")
        if all_dfs:
            return pd.concat(all_dfs, ignore_index=True)
        return pd.DataFrame()
    data=get_dividend()
    print(data)
    return


if __name__ == "__main__":
    app.run()
