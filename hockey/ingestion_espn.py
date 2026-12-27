import json

import espn_api.hockey as eaH


def load_league(league_id: int | str, year: int | str) -> eaH.League:
    """Load once per league and season, then reuse the object across helpers."""
    return eaH.League(league_id=int(league_id), year=int(year), fetch_league=True)


def export_scoring(league: eaH.League, path="espnScoring_output.json") -> dict:
    """Save the scoring snapshot and return the same data for ingestion."""
    scoring = league.settings._raw_scoring_settings
    with open(path, "w", encoding="utf-8") as file:
        json.dump(scoring, file, indent=4, ensure_ascii=False)
    return scoring


def espn_getScoring(leagueID, year):
    """Keep the original one-shot export API for existing scripts."""
    export_scoring(load_league(leagueID, year))
