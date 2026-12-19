import argparse
import asyncio
import json
from pathlib import Path

import asyncpg
from db.pool import database_url


async def seed(count, output):
    conn = await asyncpg.connect(database_url())
    try:
        async with conn.transaction():
            seller = await conn.fetchval(
                "INSERT INTO users(first_name,last_name) VALUES('Load','Test') RETURNING id"
            )
            rows = await conn.fetch(
                """INSERT INTO advertisements(seller_id,name,description,category,images_qty)
                   SELECT $1,'Load test','Seeded item',1,n%3 FROM generate_series(1,$2::int) n
                   RETURNING id""", seller, count,
            )
        output.write_text(json.dumps([row["id"] for row in rows]))
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--output", type=Path, default=Path("load/items.json"))
    args = parser.parse_args()
    asyncio.run(seed(args.count, args.output))
