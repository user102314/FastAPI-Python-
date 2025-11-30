from pydantic import BaseModel
from datetime import datetime
from typing import Optional

class Stock(BaseModel):
    id_stock: int
    nom_stock: str
    stock_disponible: int
    stock_reste: int
    prix_stock: float
    etat: str
    id_company: Optional[int] = None
    owner_client_id: Optional[int] = None

class StockHistoryPrice(BaseModel):
    id: Optional[int] = None
    id_stock: int
    prix: float
    date_creation: datetime