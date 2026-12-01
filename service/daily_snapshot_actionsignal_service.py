from sqlalchemy.orm import Session
from database.models import DailySnapshotActionSignal
from database.repository import DailySnapshotActionSignalRepo

class DailyActionSignalService:
    """
    Business logic for managing the stock universe.
    """

    def __init__(self, session:Session):
        self.repository = DailySnapshotActionSignalRepo(session)
        self.session = session 

    def save_stock(self, action_signal:DailySnapshotActionSignal)-> None:
        """
        Save a single stock ticker.
        """

        self.repository.save(action_signal)

    def save_stocks(self, actoon_signal:list[DailySnapshotActionSignal])-> int:
        """
        Save multiple stocks.
        returns:
                number of stocks saved.
        """

        count = self.repository.save_many(actoon_signal)
        self.session.commit()
        return count 

    def get_stock(self, ticker:str)-> DailySnapshotActionSignal | None:
        """
        Retrieve one stock by ticker
        """
        return self.repository.get_by_ticker(ticker)

    def get_all_stocks(self)-> list[DailySnapshotActionSignal]:
        """
        Retrieve every stock
        """
        return self.repository.get_all()

    def stock_exists(self, ticker:str)-> bool:
        """
        Check whether a stock exists.
        """

        return self.repository.exists(ticker)

    def delete_stock(self, ticker:str)-> bool:
        """
        Delete one stock.
        Return true if deleted and false if not found.
        """

        return self.repository.delete(ticker)

    def update_stock(self, actionsignal:DailySnapshotActionSignal)-> None:
        """
        Update an existing stock.
        """

        self.repository.update(actionsignal)
        