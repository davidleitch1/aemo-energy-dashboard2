"""Half-hour regional prices for anything measured in 30-minute steps."""
from __future__ import annotations

# prices30 holds raw 5-minute prices, six per half-hour, from 1 Oct 2021 to
# 04:30 on 1 Jul 2024. Joining it to 30-minute generation on the timestamp picks
# only the last of the six, so those rows are averaged to the half-hour here.
# Outside that window each row is already the half-hour price and is used as is.
# Any query that prices 30-minute generation should read from this.
PRICES_HALF_HOUR = """(
    SELECT settlementdate, regionid, rrp FROM prices_30min
     WHERE settlementdate <= TIMESTAMP '2021-10-01 00:00:00'
        OR settlementdate >  TIMESTAMP '2024-07-01 04:30:00'
    UNION ALL
    SELECT time_bucket(INTERVAL 30 MINUTE, settlementdate - INTERVAL 1 SECOND)
             + INTERVAL 30 MINUTE AS settlementdate,
           regionid, AVG(rrp) AS rrp
      FROM prices_30min
     WHERE settlementdate >  TIMESTAMP '2021-10-01 00:00:00'
       AND settlementdate <= TIMESTAMP '2024-07-01 04:30:00'
     GROUP BY 1, 2
)"""


def price_source(table: str) -> str:
    """What to put after FROM / JOIN for a price table name."""
    return PRICES_HALF_HOUR if table in ("prices30", "prices_30min") else table
