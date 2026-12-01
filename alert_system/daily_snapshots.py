import pandas as pd

#importing the function

from alert_system.rules import (
    filtered_watchlist_df,
    filtered_action_signal
)

from config.logging_config import (
    setup_logging,
    get_logger
)

setup_logging()
logger=get_logger(__name__)

def save_snapshot(df:pd.DataFrame, status_column:str):
    """
    Reads today's filtered data.
    Saves today's filtered  data for tomorrow.
    """


def get_yesterday_snapshot():
    pass 



if __name__ == "__main__":
    logger.info(f"Starting To Retrieve Yesterday & Today's Snapshots")
    