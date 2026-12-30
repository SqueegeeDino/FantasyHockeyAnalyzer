from contextlib import closing

import streamlit as st
import sqlite3
import pandas as pd
from hockey.config import DB_PATH
import hockey.databaseManager as dbm
import hockey.scoring as hSc
import hockey.pipeline as hPipe
from hockey.display import prepare_display
import webapp.webHelpers as wh
import hockey.config as cfg
import hockey.ingestion_ff as ingFF

# We may move these to hocky/config.py
# === Variables used in frontend generation
teams = [
    "Anaheim Ducks",
    "Boston Bruins",
    "Buffalo Sabres",
    "Calgary Flames",
    "Carolina Hurricanes",
    "Chicago Blackhawks",
    "Colorado Avalanche",
    "Columbus Blue Jackets",
    "Dallas Stars",
    "Detroit Red Wings",
    "Edmonton Oilers",
    "Florida Panthers",
    "Los Angeles Kings",
    "Minnesota Wild",
    "Montreal Canadiens",
    "Nashville Predators",
    "New Jersey Devils",
    "New York Islanders",
    "New York Rangers",
    "Ottawa Senators",
    "Philadelphia Flyers",
    "Pittsburgh Penguins",
    "San Jose Sharks",
    "Seattle Kraken",
    "St. Louis Blues",
    "Tampa Bay Lightning",
    "Toronto Maple Leafs",
    "Utah Mammoth",
    "Vancouver Canucks",
    "Vegas Golden Knights",
    "Washington Capitals",
    "Winnipeg Jets",
]
fantasy_services = [
      "ESPN",
      "Yahoo",
      "Fantrax",
      "FleaFlicker"
]

#TEMPORARY (OFFLINE)
fakeTeams = [
     "Cormac's Team",
     "Team 2",
     "The Balls",
     "Punny Team Name"
]

# === FUNCTIONS ===
def get_rankings(min_games, l_cleanedFilter):
    hSc.dbBuildUnifiedFantasyView(False)

    query = """
        SELECT *
        FROM unified_fantasy_points
        WHERE gamesPlayed >= ?
          AND (? = 0 OR freeAgent = 1)
    """
    params = [min_games, faVal]

    if l_cleanedFilter:
        placeholders = ", ".join("?" for _ in l_cleanedFilter)
        query += f" AND teamAbbrevs IN ({placeholders})"
        params.extend(l_cleanedFilter)

    query += " ORDER BY fantasy_points_total DESC"

    with closing(sqlite3.connect(DB_PATH)) as conn:
        return pd.read_sql_query(query, conn, params=params)

# === Top of page generation
st.set_page_config(layout="wide")
st.title("Fantasy Hockey Analyzer")

# Team select dialog popup
@st.dialog("Select your team")
def myTeam(teamList):
      st.write("Select your team from the list:")
      for i, item in enumerate(teamList):
          if st.button(item, key=f"btn_{i}_{item}", width="stretch"):
               st.session_state["selected_item"] = item
               st.rerun()
      if "selected_item" in st.session_state:
            st.write(f"Selected: **{st.session_state['selected_item']}**")

# === SIDEBAR ===
with st.sidebar:
      st.header("Settings")
      st.write("This is where you can set your league settings and filters.")
      with st.form("leagueURL_form", clear_on_submit=True):          
            leagueURL = st.text_input(
                  label="League URL",
                  placeholder="Paste URL here",
                  key="input_url",
                  help="Paste complete league home URL here",
                  type="url",
                  icon=":material/link:"
                  )
            submitted = st.form_submit_button("Go")
      # If the league URL box is updated with "Enter"
      if submitted and leagueURL:
           cfg.LEAGUE_ID_STR, cfg.LEAGUE_TYPE = wh.findLeagueFromURL(leagueURL)
           print(f"League ID: {cfg.LEAGUE_ID_STR}")
           print(f"League type: {cfg.LEAGUE_TYPE}")
           st.write(f"League URL: {leagueURL}")
           teamList = ingFF.ff_apiGetTeams(cfg.LEAGUE_ID_STR)
           myTeam(teamList) # Use "teams" as a standin without network
           cfg.MY_TEAM = myTeam
      if "selected_item" in st.session_state:
           st.write(f"Selected team: **{st.session_state['selected_item']}**")
      
      reload_requested = st.button("Reload Stats", 
                  key="reloadStats", 
                  help="Fetch current NHL statistics and update availability from FleaFlicker league rosters.",
                  )

# === TOPPER ===
with st.container(border=True):
      col1, col2, col3, col4 = st.columns([1,2,2,1]) # Define columns then their ratios
      with col1:
            check1 = st.checkbox("Free Agent Only", key="faCheckBool"),
      with col2:
            min_games = st.slider("Minimum Games Played", 0, 84, 10)
      with col3:
            teamFilter = st.multiselect(
                  label="Filter by team:",
                  options=(teams),
                  width=600
                  )

cleanedFilter = dbm.normalize_team_list(teamFilter)
if st.session_state.faCheckBool:
        faVal = 1
else:
        faVal = 0
rankings = get_rankings(min_games, cleanedFilter)

# === TABLE ===
with st.container(border=True, horizontal=True):
    rankings_filtered = wh.filter_dataframe(rankings)

# Reserve the status and table slots before starting the blocking refresh.
status_area = st.empty()
table_area = st.empty()

# === FUNCTIONALITY ===
# Reload
if reload_requested:
    table_area.skeleton(height=420)
    with status_area.container():
        status = st.status("Reloading statistics…", expanded=True)
        step = status.empty()

        def show_status(message):
            step.write(message)
            status.update(label=message)

        try:
            hPipe.buildStatsBasic(
                on_status=show_status,
            )
        except Exception as exc:
            status.update(label="Refresh failed", state="error", expanded=True)
            status.error(str(exc))
            status.write("Showing the last saved data. Some earlier refresh steps may have completed.")
        else:
            status.update(label="Statistics refreshed", state="complete", expanded=False)



# Labels, tooltips, other table config items
DEFAULT_VISIBLE_COLUMNS = [
    "playerFullName",
    "positionCode",
    "gamesPlayed",
    "fantasy_points_total",
    "fantasy_points_per_game",
    "freeAgent",
    "teamAbbrevs",
]

def stat_column(label, help_text, fmt="%d"):
    return st.column_config.NumberColumn(label, help=help_text, format=fmt)


COLUMN_CONFIG = {
      "ff_id": stat_column("FF ID", "Fleaflicker player ID"),
      "seasonId": stat_column("Season", "NHL season as start year and end year"),
      "lastName": st.column_config.Column("Last Name", help="Player surname"),
      "playerType": st.column_config.Column("Player Type", help="Skater or goalie"),
      "shootsCatches": st.column_config.Column("Shoots/Catches", help="Shooting or catching side (L or R)"),
      "goals": stat_column("G", "Goals scored"),
      "assists": stat_column("A", "Assists"),
      "points": stat_column("PTS", "Goals plus assists"),
      "pointsPerGame": stat_column("PTS/GP", "NHL points per game", "%.3f"),
      "plusMinus": stat_column("+/-", "Plus/minus rating"),
      "penaltyMinutes": stat_column("PIM", "Penalty minutes"),
      "evGoals": stat_column("EVG", "Even-strength goals"),
      "evPoints": stat_column("EVP", "Even-strength points"),
      "ppGoals": stat_column("PPG", "Power-play goals"),
      "ppPoints": stat_column("PPP", "Power-play points"),
      "shGoals": stat_column("SHG", "Short-handed goals"),
      "shPoints": stat_column("SHP", "Short-handed points"),
      "gameWinningGoals": stat_column("GWG", "Game-winning goals"),
      "otGoals": stat_column("OTG", "Overtime goals"),
      "shots": stat_column("SOG", "Shots on goal"),
      "shootingPct": stat_column("S%", "Shooting percentage", "percent"),
      "faceoffWinPct": stat_column("FO%", "Faceoff win percentage", "percent"),
      "hits": stat_column("HIT", "Hits"),
      "blockedShots": stat_column("BLK", "Shots blocked"),
      "timeOnIcePerGame": st.column_config.TextColumn("TOI/GP", help="Skater ice time per game (minutes:seconds)"),
      "realtimeTOI": st.column_config.TextColumn("RT TOI/GP", help="Realtime report ice time per game (minutes:seconds)"),
      "gamesStarted": stat_column("GS", "Games started in goal"),
      "wins": stat_column("W", "Goalie wins"),
      "losses": stat_column("L", "Goalie losses"),
      "otLosses": stat_column("OTL", "Overtime losses"),
      "ties": stat_column("T", "Ties"),
      "shutouts": stat_column("SO", "Shutouts"),
      "shotsAgainst": stat_column("SA", "Shots against"),
      "saves": stat_column("SV", "Saves"),
      "savePct": stat_column("SV%", "Save percentage", "percent"),
      "goalsAgainst": stat_column("GA", "Goals against"),
      "goalsAgainstAverage": stat_column("GAA", "Goals against per 60 minutes", "%.2f"),
      "timeOnIce": st.column_config.TextColumn("TOI", help="Total goalie ice time (minutes:seconds)"),
      "nhl_id": st.column_config.NumberColumn(
            label="NHL ID",
            help="Unique player ID assigned by the NHL",
            format="%d",
      ),
      "playerFullName": st.column_config.Column(
            label="Player",
            help="Full name of player"
      ),
      "positionCode": st.column_config.Column(
            label="Position",
            help="Registered positions of player (not always 100% accurate)"
      ),
      "gamesPlayed": st.column_config.Column(
            label="GP",
            help="Games played"
      ),
      "fantasy_points_total": st.column_config.Column(
            label="FPT",
            help="Fantasy Points Total"
      ),
      "fantasy_points_per_game": st.column_config.Column(
            label="FP/G",
            help="Fantasy Points per Game"
      ),
      "freeAgent": st.column_config.Column(
            label="Availability",
            help="FA: unrostered. Rostered: on a fantasy team. Unknown: no matched fantasy player ID."
      ),
      "teamAbbrevs": st.column_config.Column(
            label="Team",
            help="Current team"
      ),
}

selection_mode = "single-cell"

display_rankings = prepare_display(rankings_filtered, rename_columns=False)
table_event = table_area.dataframe(
    display_rankings,
    column_config=COLUMN_CONFIG,
    column_order=DEFAULT_VISIBLE_COLUMNS,
    hide_index=True, 
    width="stretch",
    on_select="rerun",
    selection_mode=selection_mode)

if table_event.selection.cells:
    row_position, _ = table_event.selection.cells[0]
    selected_player = rankings_filtered.iloc[row_position]
    st.subheader(selected_player["playerFullName"])
    st.write(display_rankings.iloc[row_position].astype("string").rename("Value"))
