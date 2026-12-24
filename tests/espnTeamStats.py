import hockey.ingestion_espn as iESPN
import json
import espn_api.hockey as eaH
from hockey.global_helpers import dump
from hockey.global_helpers import debug_print as dPrint

leagueID = 190894274
year = 2027

league = eaH.League(
    league_id=leagueID,
    year=year,
    fetch_league=True
)

matchup = league.matchup

#iESPN.espn_getStandings(190894274, 2027)

def map_teamIDs() -> dict:
    team_list = []
    team_index = {}
    for i in range(32):
        team_data = league.get_team_data(i)
        if team_data == None:
            continue
        else:
            team_name = team_data.team_name
            team_index[i] = team_data.team_name
    return(team_index)

def espn_getStandings(id):
    team_stats = league.get_team_data(i).stats
    return team_stats


team_ids = map_teamIDs()
dPrint(team_ids)
'''
for i in team_ids:
    print(f"Team Stats: {league.get_team_data(i).team_name} {espn_getStandings(i)}")
'''

print(f"Matchup IDs: {league.matchup_ids}")
print("Done")