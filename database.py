import os
import asyncpg
from dotenv import load_dotenv

load_dotenv()

DB_URL = os.getenv("DB_URL")

class Database:
    def __init__(self):
        self.pool = None

    async def connect(self):
        if not self.pool:
            try:
                self.pool = await asyncpg.create_pool(DB_URL)
                print("Database connection pool created.")
            except Exception as e:
                print(f"Error creating connection pool: {e}")
                raise e

    async def disconnect(self):
        if self.pool:
            await self.pool.close()
            print("Database connection pool closed.")

    async def fetch_rows(self, query: str, *args):
        if not self.pool:
            await self.connect()
        async with self.pool.acquire() as connection:
            return await connection.fetch(query, *args)

db = Database()
