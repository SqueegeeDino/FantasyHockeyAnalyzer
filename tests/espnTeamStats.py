import hockey.ingestion_espn as iESPN
import json
from hockey.global_helpers import dump
from hockey.global_helpers import debug_print as dPrint
import csv
import statistics
import pandas as pd
from pprint import pprint

leagueID = 190894274
year = 2027

league = iESPN.load_league(leagueID, year)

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

def get_teamStats():
    team_stats = []

    for team in league.teams:
        team_stats.append({
            "Team": team.team_name,
            **(team.stats or {})
        })

    df = pd.DataFrame(team_stats)

    # Rename unidentified stat
    df.rename(columns={"16": "PTS"}, inplace=True)

    # Calculate goalie save percentage
    df["SV%"] = (df["SV"] / df["SA"].replace(0, float("nan"))).round(3)

    # Organize columns
    columns = [
        "Team",
        "G", "A", "PTS", "+/-",
        "PPG", "PPA", "PPP", "SHA", "SHP",
        "FOW", "SOG", "HIT", "BLK",
        "W", "L", "OTL", "SO", "SA", "GA", "SV", "SV%"
    ]

    # Retain any additional stats ESPN provides
    extra_columns = [col for col in df.columns if col not in columns]

    df = df.reindex(columns=columns + extra_columns)

    # Export to CSV
    df.to_csv("espn_TeamStats.csv", index=False, encoding="utf-8-sig")

def get_Matchups():
    for week in range(1, league.currentMatchupPeriod + 1):
        matchups = league.scoreboard(matchupPeriod=week)

        for matchup in matchups:
            if matchup.winner not in ("HOME", "AWAY", "TIE"):
                continue

            print(
                f"Week {week}: "
                f"{matchup.home_team.team_name} "
                f"{matchup.home_final_score} - "
                f"{matchup.away_final_score} "
                f"{matchup.away_team.team_name}"
            )

def matchup_Difference():
    data = {
        "Home_Team": [],
        "Home_Score": [],
        "Away_Team": [],
        "Away_Score": []
    }
    for week in range(1, league.currentMatchupPeriod + 1):
        matchups = league.scoreboard(matchupPeriod=week)

        for matchup in matchups:
            if matchup.winner not in ("HOME", "AWAY", "TIE"):
                continue
            data["Home_Team"].append(matchup.home_team)
            data["Home_Score"].append(matchup.home_final_score)
            data["Away_Team"].append(matchup.away_team)
            data["Away_Score"].append(matchup.away_final_score)

    with open("matchupDifference_output.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(data.keys())  # Write headers
        writer.writerows(zip(*data.values()))  # Transpose and write rows

def team_Scores():
    data = {
        "Team_Name": [],
        "Standing": [],
        "Longest Win Streak": [],
        "Total": [],
        "Average": [],
        "Highest": [],
        "Lowest": [],
        "Standard Deviation": []
    }
    for team in league.teams:
        scores = []
        streak = longest = 0
        for matchup in team.schedule:
            if matchup.winner not in ("HOME", "AWAY", "TIE"):
                continue
            home = matchup.home_team == team
            scores.append(matchup.home_final_score if home else matchup.away_final_score)
            won = matchup.winner == ("HOME" if home else "AWAY")
            streak = streak + 1 if won else 0
            longest = max(longest, streak)

        if scores:
            data["Team_Name"].append(team.team_name)
            data["Standing"].append(team.standing)
            data["Longest Win Streak"].append(longest)
            data["Total"].append(sum(scores))
            data["Average"].append(statistics.mean(scores))
            data["Highest"].append(max(scores))
            data["Lowest"].append(min(scores))
            data["Standard Deviation"].append(statistics.pstdev(scores))

    best = max(data["Longest Win Streak"], default=0)
    if best:
        leaders = [name for name, wins in zip(data["Team_Name"], data["Longest Win Streak"]) if wins == best]
        print(f"Longest win streak ({best}): {', '.join(leaders)}")
    else:
        print("No wins recorded yet.")

    with open("matchupScores_output.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(data.keys())  # Write headers
        writer.writerows(zip(*data.values()))  # Transpose and write rows

def get_rosters_detailed():
    """Get existing rosters"""
    for team in league.teams:
        print(f"Team name: {team.team_name}")
        for player in team.roster:
            pprint(player.__dict__)

def get_rosters():
    for team in league.teams:
        print(f"Team name: {team.team_name}")
        for player in team.roster:
            print(f"Player: {player.name} - ID: {player.playerId}")
get_rosters()