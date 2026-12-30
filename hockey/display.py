import pandas as pd

COLUMN_LABELS = {
    "playerFullName": "Player",
    "positionCode": "Position",
    "gamesPlayed": "Games Played",
    "fantasy_points_total": "Fantasy Points",
    "fantasy_points_per_game": "Points per Game",
    "freeAgent": "Availability",
    "teamAbbrevs": "Team",
}

def format_availability(value):
    if pd.isna(value):
        return "Unknown"
    return {1: "FA", 0: "Rostered"}.get(value, "Unknown")


def format_ice_time(seconds):
    if pd.isna(seconds):
        return None
    minutes, remainder = divmod(int(seconds + 0.5), 60)
    return f"{minutes:02d}:{remainder:02d}"


VALUE_FORMATTERS = {
    "freeAgent": format_availability,
    "timeOnIcePerGame": format_ice_time,
    "realtimeTOI": format_ice_time,
    "timeOnIce": format_ice_time,
}


def prepare_display(data: pd.DataFrame, *, rename_columns: bool = True) -> pd.DataFrame:
    display = data.copy()

    for column, formatter in VALUE_FORMATTERS.items():
        if column in display.columns:
            display[column] = display[column].map(formatter)
            if formatter is format_ice_time:
                # Equal widths keep text sorting chronological for season totals.
                times = display[column].astype("string")
                width = times.str.len().max()
                if pd.notna(width):
                    display[column] = times.str.zfill(int(width))

    if rename_columns:
        return display.rename(columns=COLUMN_LABELS)
    return display
