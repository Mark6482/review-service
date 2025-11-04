from typing import Generator
from src.db.session import get_database

def get_db() -> Generator:
    try:
        db = get_database()
        yield db
    finally:
        pass