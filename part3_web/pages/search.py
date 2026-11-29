from time import perf_counter

from flask import Blueprint, current_app, g, has_request_context, render_template, request

from db import DatabaseError, query

bp = Blueprint("search", __name__)
NAV_TITLE = "Search"

SEARCH_TYPES = (("all", "All"), ("players", "Players"), ("teams", "Teams"))
PAGE_SIZE = 25
MIN_INJURIES = 10
TEAM_NAMES = {
    "ARI": "Arizona Cardinals",
    "ATL": "Atlanta Falcons",
    "BAL": "Baltimore Ravens",
    "BUF": "Buffalo Bills",
    "CAR": "Carolina Panthers",
    "CHI": "Chicago Bears",
    "CIN": "Cincinnati Bengals",
    "CLE": "Cleveland Browns",
    "DAL": "Dallas Cowboys",
    "DEN": "Denver Broncos",
    "DET": "Detroit Lions",
    "GB": "Green Bay Packers",
    "HOU": "Houston Texans",
    "IND": "Indianapolis Colts",
    "JAX": "Jacksonville Jaguars",
    "KC": "Kansas City Chiefs",
    "LA": "Los Angeles Rams",
    "LAC": "Los Angeles Chargers",
    "LV": "Las Vegas Raiders",
    "MIA": "Miami Dolphins",
    "MIN": "Minnesota Vikings",
    "NE": "New England Patriots",
    "NO": "New Orleans Saints",
    "NYG": "New York Giants",
    "NYJ": "New York Jets",
    "PHI": "Philadelphia Eagles",
    "PIT": "Pittsburgh Steelers",
    "SEA": "Seattle Seahawks",
    "SF": "San Francisco 49ers",
    "TB": "Tampa Bay Buccaneers",
    "TEN": "Tennessee Titans",
    "WAS": "Washington Commanders",
}
EXTRA_TEAM_NAMES = {
    "LAR": "Los Angeles Rams",
    "OAK": "Oakland Raiders",
    "SD": "San Diego Chargers",
    "STL": "St. Louis Rams",
}


def search_query(sql, params=None):
    if not has_request_context():
        return query(sql, params)
    started = perf_counter()
    try:
        return query(sql, params)
    finally:
        g.search_query_ms = getattr(g, "search_query_ms", 0.0) + (perf_counter() - started) * 1000


def team_period():
    return {"surfaces": {
        surface: {"games": 0, "injuries": 0, "rate": None}
        for surface in ("Synthetic", "Natural", "Unknown")
    }}


def attach_team_summaries(teams):
    if not teams:
        return
    by_team = {team["team"]: team for team in teams}
    for team in teams:
        team["summary"], team["seasons"] = team_period(), {}
    placeholders = ", ".join(["%s"] * len(teams))
    rows = search_query(
        "SELECT team, season, surface, games, injuries FROM league_injury_rates"
        f" WHERE team IN ({placeholders}) ORDER BY team, season DESC, surface",
        tuple(by_team),
    )
    for row in rows:
        team = by_team[row["team"]]
        season = team["seasons"].setdefault(row["season"], team_period())
        surface = row["surface"] if row["surface"] in ("Synthetic", "Natural") else "Unknown"
        for period in (team["summary"], season):
            totals = period["surfaces"][surface]
            totals["games"] += row["games"]
            totals["injuries"] += row["injuries"]
    for team in teams:
        for period in [team["summary"], *team["seasons"].values()]:
            for totals in period["surfaces"].values():
                totals["rate"] = totals["injuries"] / totals["games"] if totals["games"] > 0 else None
            period["insufficient"] = any(
                period["surfaces"][surface]["injuries"] < MIN_INJURIES
                or period["surfaces"][surface]["games"] <= 0
                for surface in ("Synthetic", "Natural")
            )
        team["seasons"] = [
            {"season": season, **period}
            for season, period in sorted(team["seasons"].items(), reverse=True)
        ]


def load_teams(q):
    term = " ".join(q.split()).casefold()
    names = TEAM_NAMES | EXTRA_TEAM_NAMES
    codes = [code for code, name in names.items() if term in name.casefold()]
    # nflverse uses LA; accept the common LAR abbreviation without relabeling rows.
    if term == "lar":
        codes.append("LA")
    pattern = "%" + term.upper().replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%"
    sql = "SELECT DISTINCT team FROM league_injury_rates WHERE UPPER(team) LIKE %s ESCAPE '!'"
    params = [pattern]
    if codes:
        placeholders = ", ".join(["%s"] * len(codes))
        sql += f" OR UPPER(team) IN ({placeholders})"
        params.extend(codes)
    rows = search_query(sql + " ORDER BY team", tuple(params))
    return [{"team": row["team"], "name": names.get(row["team"].upper(), row["team"])} for row in rows]


def attach_injury_plays(players):
    by_player = {player["player_key"]: player for player in players}
    for player in players:
        player["injury_plays"] = []
        player["injury_surfaces"] = {surface: 0 for surface in ("Synthetic", "Natural", "Unknown")}
    injured_ids = [player["player_key"] for player in players if player["injuries"] > 0]
    placeholders = ", ".join(["%s"] * len(injured_ids))
    rows = search_query(
        "SELECT player_key, play_key, field_type FROM play_features"
        f" WHERE is_injury = %s AND player_key IN ({placeholders})"
        " ORDER BY player_key, play_key",
        (True, *injured_ids),
    ) if injured_ids else []
    for row in rows:
        player = by_player[row["player_key"]]
        player["injury_plays"].append(row["play_key"])
        surface = row["field_type"] if row["field_type"] in ("Synthetic", "Natural") else "Unknown"
        player["injury_surfaces"][surface] += 1
    for player in players:
        player["injury_details_complete"] = len(player["injury_plays"]) == int(player["injuries"])
        player["insufficient"] = not player["injury_details_complete"] or any(
            player["injury_surfaces"][surface] < MIN_INJURIES
            for surface in ("Synthetic", "Natural")
        )


def load_players(q, page):
    pattern = f"%{q}%"
    counts = search_query(
        "SELECT COUNT(DISTINCT player_key) AS total FROM play_features"
        " WHERE CAST(player_key AS CHAR) LIKE %s",
        (pattern,),
    )
    total = counts[0]["total"]
    total_pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
    page = min(page, max(1, total_pages))
    players = search_query(
        "SELECT player_key,"
        " GROUP_CONCAT(DISTINCT NULLIF(TRIM(roster_position), '')"
        " ORDER BY NULLIF(TRIM(roster_position), '') SEPARATOR ', ') AS positions,"
        " COUNT(DISTINCT game_id) AS games, COUNT(*) AS plays,"
        " COUNT(CASE WHEN field_type = %s THEN 1 END) AS synthetic_plays,"
        " COUNT(CASE WHEN field_type = %s THEN 1 END) AS natural_plays,"
        " SUM(is_injury) AS injuries FROM play_features"
        " WHERE CAST(player_key AS CHAR) LIKE %s"
        " GROUP BY player_key"
        " ORDER BY player_key LIMIT %s OFFSET %s",
        ("Synthetic", "Natural", pattern, PAGE_SIZE, (page - 1) * PAGE_SIZE),
    ) if total else []
    for player in players:
        player["unknown_plays"] = player["plays"] - player["synthetic_plays"] - player["natural_plays"]
    return players, total, total_pages, page


@bp.route("/search")
def index():
    g.search_query_ms = 0.0
    q = request.args.get("q", "").strip()
    search_type = request.args.get("type", "all").strip().lower()
    if search_type not in {key for key, _ in SEARCH_TYPES}:
        search_type = "all"
    page = max(1, request.args.get("page", 1, type=int))

    players, player_total, total_pages = None, 0, 0
    teams = None
    error, status = None, 200
    if q and search_type != "teams" and q.isascii() and q.isdecimal():
        try:
            players, player_total, total_pages, page = load_players(q, page)
            attach_injury_plays(players)
        except DatabaseError:
            error = "Player search is unavailable. Please try again later."
            status = 503

    if q and search_type != "players" and not error:
        try:
            teams = load_teams(q)
            attach_team_summaries(teams)
        except DatabaseError:
            error = "Team search is unavailable. Please try again later."
            status = 503

    result_total, query_ms = None, None
    if not error and (players is not None or teams is not None):
        result_total = player_total + len(teams or [])
        query_ms = g.search_query_ms

    return render_template(
        "search.html", q=q, search_type=search_type, page=page,
        search_types=SEARCH_TYPES, players=players, player_total=player_total,
        total_pages=total_pages, page_size=PAGE_SIZE, search_error=error,
        viewer_available="play_viewer.index" in current_app.view_functions,
        teams=teams, min_injuries=MIN_INJURIES,
        result_total=result_total, query_ms=query_ms,
    ), status
