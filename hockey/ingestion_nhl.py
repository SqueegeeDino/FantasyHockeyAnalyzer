import sqlite3
from datetime import datetime
import requests as rq
from concurrent.futures import ThreadPoolExecutor
import json
import math
# Hockey/Fantasy imports
import hockey.nhlAPI as nhlAPI
from nhlpy import NHLClient
from hockey.config import DB_PATH
from hockey.config import SEASON
from hockey.global_helpers import debug_print as dPrint

# // NHL API specifics
client = NHLClient()
NHL_BASE = "https://api.nhle.com/stats/rest/en"
# Helper function to clean names
def _clean_name(ntype, name):
    """
    Clean the name of the player or team
    """
    return name[ntype]['default']

# Fixes for known data issues in the NHL player index
def _dbPlayerIndexNHLFix():
    conn = sqlite3.connect(DB_PATH) # Connect to the database. If one doesn't exist, creates it
    cur = conn.cursor() # Create a cursor. This is used to execute SQL commands and fetch results

    # Standardize position names
    cur.execute("""
    UPDATE player_index_nhl
    SET pos = 'LW'
    WHERE pos = 'L';
                """)

    cur.execute("""
    UPDATE player_index_nhl
    SET pos = 'RW'
    WHERE pos = 'R';
    """)

    conn.commit()
    conn.close()

# Map Python types → SQLite types
def _infer_type(value):
    if isinstance(value, int):
        return "INTEGER"
    elif isinstance(value, float):
        return "REAL"
    else:
        return "TEXT"

# dbPlayerIndexNHLPop populates the player_index_nhl table using NHL player info
def dbPlayerIndexNHLPop():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS player_index_nhl (
            nhl_id INTEGER UNIQUE,
            name   TEXT,
            pos    TEXT,
            team   TEXT
        )
    """)

    teams = client.teams.teams()
    team_abbrs = [t["abbr"] for t in teams]

    rows = []

    # fetch all rosters in parallel
    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = [ex.submit(fetch_team_roster, abbr) for abbr in team_abbrs]
        for fut in futures:
            team_abbr, roster = fut.result()
            players = roster["forwards"] + roster["defensemen"] + roster["goalies"]
            for p in players:
                nhl_id = p["id"]
                first = _clean_name("firstName", p)
                last = _clean_name("lastName", p)
                name = f"{first} {last}"
                pos = p.get("positionCode", "")
                if pos == "L":
                    pos = "LW"
                elif pos == "R":
                    pos = "RW"
                rows.append((nhl_id, name, pos, team_abbr))

    # single bulk insert
    cur.executemany(
        "INSERT OR REPLACE INTO player_index_nhl (nhl_id, name, pos, team) VALUES (?, ?, ?, ?)",
        rows,
    )

    conn.commit()
    conn.close()
    _dbPlayerIndexNHLFix()
    print(f"✅ dbPlayerIndexNHLPop (parallel) — inserted {len(rows)} players")

# Fetch all the team rosters for the dbPlayerIndexNHLPop function to use
def fetch_team_roster(team_abbr, debug=True):
    roster = client.teams.team_roster(team_abbr=team_abbr, season=str(SEASON))
    if debug == True:
        print(f"Fetched team: {team_abbr}")
    return team_abbr, roster

# This will replace rawstats_dynamic_skater from hockey.nhlAPI.py
def fetch_Rawstats(goalie: bool = False,
                  limit: int = 100,
                  season = SEASON,
                  start: int = 0,
                  debug: bool = False):
    """
    Fetches the basic raw stats like goals, shots, assists, etc.

    Args:
        goalie: False returns skaters, true goalies,
        limit: Max results per page
        season: Return the stats for a specific season
    """

    # GameTypeId=2 is regular season, 3 for playoffs
    # Sort options: https://gitlab.com/dword4/nhlapi/-/blob/master/stats-api.md#skater-summary
    # Sort desc is high to low, asc is low to high
    endpointSkater = "https://api.nhle.com/stats/rest/en/skater/summary"
    endpointGoalie = "https://api.nhle.com/stats/rest/en/goalie/summary"
    if goalie: # If goalie = true, sort the endpoint by wins and use the goalie version
        sort = "wins"
        endpoint = endpointGoalie
    else: # Else just runs for skaters
        sort = "points"
        endpoint = endpointSkater
    params = {
        "limit": limit,
        "start": start,
        "sort": sort,
        "dir": "desc",
        "cayenneExp": f"seasonId={SEASON} and gameTypeId=2"
    }

    resp = rq.get(endpoint, params=params)
    resp.raise_for_status()

    if debug:
        dPrint(f"Rawstats URL: {resp.url}")
        dPrint(f"Goalie bool: {goalie}")
        data = resp.json()
        with open(f"fetch_rawstats_goalie{goalie}.json", "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
    return resp.json()

# Uses fetch_Rawstats() to iterate through enough pages to grab all players
def populate_rawstats(season = SEASON,
                      debug: bool = False):
    conn = sqlite3.connect(DB_PATH)
    if debug:
        dPrint(f"Start")

    cur = conn.cursor()
    
    TABLE_NAME_SKATER = "rawstats_dynamic_skater"
    TABLE_NAME_GOALIE = "rawstats_dynamic_goalie"
    total_skater = fetch_Rawstats(goalie=False).get("total")
    total_goalie = fetch_Rawstats(goalie=True).get("total")

    # Data building for skaters
    total = total_skater
    iNeed = math.ceil(total/100) # Number of iterations needed
    table_name = TABLE_NAME_SKATER
    # Build skater columns
    main = fetch_Rawstats(goalie=False, start=0)
    data = main.get("data")
    columns = list(data[0].keys())
    column_defs = []
    for key in columns:
        val = next((item[key] for item in data if key in item and item[key] is not None), None)
        col_type = _infer_type(val)
        # Sets primary key
        if key == "playerId":
            column_defs.append(f"{key} {col_type} PRIMARY KEY")
        else:
            column_defs.append(f"{key} {col_type}")
    schema_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(column_defs)})"
    cur.execute(schema_sql)

    # SQLITE3 placeholders for data insertion
    placeholders = ", ".join("?" for _ in columns)
    insert_sql = f"INSERT OR REPLACE INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"

    rows_count = 0
    pages_count = 0
    for i in range(iNeed): # Each i is the next page of 100
        data = fetch_Rawstats(goalie=False, start=i*100)
        rows = data.get("data", [])
        for item in rows:
            values = [item.get(col) for col in columns]
            cur.execute(insert_sql, values)
            rows_count += 1

        conn.commit()
        pages_count += 1
    if debug:
        dPrint(f"Skater pages iterated: {pages_count}")
        dPrint(f"Skater rows inserted: {rows_count}")
    # Data building for goalies
    total = total_goalie
    iNeed = math.ceil(total/100) # Number of iterations needed
    table_name = TABLE_NAME_GOALIE
    # Build goalie columns
    main = fetch_Rawstats(goalie=True, start=0)
    data = main.get("data")
    columns = list(data[0].keys())
    column_defs = []
    for key in columns:
        val = next((item[key] for item in data if key in item and item[key] is not None), None)
        col_type = _infer_type(val)
        # Sets primary key
        if key == "playerId":
            column_defs.append(f"{key} {col_type} PRIMARY KEY")
        else:
            column_defs.append(f"{key} {col_type}")
    schema_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(column_defs)})"
    cur.execute(schema_sql)

    # SQLITE3 placeholders for data insertion
    placeholders = ", ".join("?" for _ in columns)
    insert_sql = f"INSERT OR REPLACE INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"

    rows_count = 0
    pages_count = 0
    for i in range(iNeed): # Each i is the next page of 100
        data = fetch_Rawstats(goalie=True, start=i*100)
        rows = data.get("data", [])
        for item in rows:
            values = [item.get(col) for col in columns]
            cur.execute(insert_sql, values)
            rows_count += 1

        conn.commit()
        pages_count += 1
    if debug:
        dPrint(f"Goalie pages iterated: {pages_count}")
        dPrint(f"Goalie rows inserted: {rows_count}")
    conn.close()
    dPrint("Populated rawstats")

# Bloodline Alpha endpoint, not currently used
# Probably will be applicable for deep dives into specific player stats
def fetch_hits_blocks_for_player(player_id: int, season_id: int):
    # PSEUDOCODE: you’ll need to confirm the real URL/params
    # based on that “get_NHL_Player_game_logs” description.
    #
    # This is what it conceptually looks like:
    #
    endpoint = "https://api.bloodlinealpha.com/nhl/players/game-log?playerId={}&seasonId=20262027&gameTypeId=2&isAggregate=true&isAscending=false&properties=hits,blockedShots"  # <- fill in real endpoint
    params = {
        "playerId": player_id,
        "seasonId": season_id,
        "gameTypeId": 2,     # regular season
        "isAggregate": True,
        "properties": "hits,blockedShots"
    }

    resp = rq.get(endpoint, params=params)
    resp.raise_for_status()
    js = resp.json()

    # We expect something like { "hits": 143, "blockedShots": 82 }
    hits = js.get("hits", 0)
    blocks = js.get("blockedShots", 0)

    return hits, blocks

# Add data from fetch_hits_blocks_for_player to the rawstats_dynamic_skater table
# Calls Bloodline Alpha API 
def populate_hits_blocks():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    # Get all skaters we know about
    cur.execute("SELECT playerId, seasonId FROM rawstats_dynamic_skater")
    players = cur.fetchall()

    for player_id, season_id in players:
        result = fetch_hits_blocks_for_player(player_id, season_id)
        if result is None:
            continue
        hits, blocks = result

        cur.execute("""
            UPDATE rawstats_dynamic_skater
            SET hits = ?, blocks = ?
            WHERE playerId = ?
        """, (hits, blocks, player_id))

    conn.commit()
    conn.close()
    print("✅ hits/blocks populated")

# == RealtimeTable Functions ==
# RealtimeTable is how we find data like hits, blocks, and time on ice. There's lots of interesting stats in here for future use
LIMIT = 100
START = 0
REALTIME_URL = (
    "https://api.nhle.com/stats/rest/en/skater/realtime"
)

def dbEnsureRealtimeTable(): # Build the table inside the database
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS rawstats_dynamic_skater_realtime (
            playerId INTEGER,
            seasonId INTEGER,
            hits INTEGER,
            blockedShots INTEGER,
            timeOnIcePerGame REAL,
            PRIMARY KEY (playerId, seasonId)
        )
    """)
    conn.commit()
    conn.close()

def fetch_realtime_json(limit: int = -1, start: int = 0, season = SEASON, debug=False): # Actually call the API endpoint
    """
    Fetch the realtime data and dump it to a json response

    Args:
        limit: Default -1 returns maximum possible. Usual responses seem to be limited to 100 at a time
        start: Index starts at 0, so a page of 100 returns items 0-99
        season: Expects a 2 year 8 digit number, eg "20262027"
    """
    params = {
        "isAggregate": "true",
        "isGame": "false",
        "limit": limit,
        "start": start,
        "cayenneExp": f"seasonId={SEASON} and gameTypeId=2",
    }

    resp = rq.get(REALTIME_URL, params=params)
    resp.raise_for_status()
    if debug:
        dPrint(f"Realtime URL: {REALTIME_URL}")
        data = resp.json()

        with open("fetch_realtime_response.json", "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
    return resp.json()

def dbPopulateRealtime(limit: int = -1, season = SEASON, wipe=False, debug=False):
    """
    Fetches realtime skater data (hits, blockedShots, toi/g) for a season
    and stores it in rawstats_dynamic_skater_realtime.

    Args:
        limit: Default -1 returns maximum possible. Usual responses seem to be limited to 100 at a time, passed to fetch_realtime_json()
        start: Index starts at 0, so a page of 100 returns items 0-99, passed to fetch_realtime_json()
        season: Expects a 2 year 8 digit number, eg "20262027", passed to fetch_realtime_json()
        wipe: Wipe this season before inserting
        debug: Enable debugging functions
    """
    dbEnsureRealtimeTable()

    # Call the API once to get the total 
    data = fetch_realtime_json(debug=debug)
    total = data.get("total") # Total number of players picked up by the realtime query
    # Secure the limit value to a useable range, dividing by 0 is prevented here
    if limit == 0:
        LIMIT = 100
    elif limit < 0:
        LIMIT = total
    else:
        LIMIT = limit
    # Set the iNeed value for further pagination
    iNeed = math.ceil(total/LIMIT) # Total players divided by 100, rounded up to int. Each response returns 100 (or LIMIT) players, starting at 0 going to 99

    if debug:
        dPrint(f"Limit: {LIMIT}")
        dPrint(f"Total: {total}")
        dPrint(f"Iterations needed: {iNeed}")

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    # optional: wipe this season before inserting
    # since the endpoint is season-specific, it's safe
    if wipe:
        cur.execute("DELETE FROM rawstats_dynamic_skater_realtime WHERE seasonId = ?", (SEASON,))

    rows = data.get("data", [])
    iterations = 1
    for i in range(iNeed):
        data = fetch_realtime_json(limit=limit, start=i*100, season=season)
        rows = data.get("data", [])
        for item in rows:
            player_id = item.get("playerId")
            hits = item.get("hits", 0)
            blocked = item.get("blockedShots", 0)
            toi = item.get("timeOnIcePerGame", 0)
            # this endpoint didn't explicitly include seasonId in our sample,
            # but it's in the filter, so we can hardcode it here:
            season_id = SEASON

            cur.execute("""
                INSERT OR REPLACE INTO rawstats_dynamic_skater_realtime
                    (playerId, seasonId, hits, blockedShots, timeOnIcePerGame)
                VALUES (?, ?, ?, ?, ?)
            """, (player_id, season_id, hits, blocked, toi))
        iterations += 1

    conn.commit()
    conn.close()
    print(f"✅ Inserted/updated {len(rows*iterations)} realtime rows.")