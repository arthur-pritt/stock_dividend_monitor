from sqlalchemy.orm import Session 
from database.models import DailySnapshotWatchlist
from database.repository import DailySnapshotWatchlistRepo

class DailySnapshotWatchlistService:
    """
    Business logic for managing the daily snapshot watchlist service.
    """

    def __init__(self, session:Session):
        self.repository = DailySnapshotWatchlistRepo(session)
        self.session = session 

    def save_stock(self, dailysnapshotwatchlist:DailySnapshotWatchlist)-> None:
        """
        Save a single daily snapshot watchlist services.
        """

        self.repository.save(dailysnapshotwatchlist)

    def save_stocks(self, watchlist:list[DailySnapshotWatchlist])->int:
        """
        Save multiple watchlist stocks.
        """

        count= self.repository.save_many(watchlist)
        self.session.commit()
        return count 

    def get_stock(self, ticker:str)-> DailySnapshotWatchlist | None:
        """
        Retrieve one daily snapshot watchlist stock by ticker.
        """

        return self.repository.get_by_ticker(ticker)

    def total_stocks(self)-> int:
        """
        count all the stocks
        """

        return self.repository.count()

    def delete_stock(self, ticker:str)-> bool:
        """
        Delete one stock watchlist.
        """

        return self.repository.delete(ticker)

    def update_stock(self, watchlistService:DailySnapshotWatchlist)->None:
        """
        Update an existing stock watchlist
        """

        self.repository.update(watchlistService)