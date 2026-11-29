from flask import Blueprint, current_app, render_template, request

from db import DatabaseError, query

bp = Blueprint("search", __name__)
NAV_TITLE = "Search"

SEARCH_TYPES = (("all", "All"), ("players", "Players"), ("teams", "Teams"))
PAGE_SIZE = 25


def attach_injury_plays(players):
    by_player = {player["player_key"]: [] for player in players}
    for player in players:
        player["injury_plays"] = by_player[player["player_key"]]
    injured_ids = [player["player_key"] for player in players if player["injuries"] > 0]
    if not injured_ids:
        return
    placeholders = ", ".join(["%s"] * len(injured_ids))
    rows = query(
        "SELECT player_key, play_key FROM play_features"
        f" WHERE is_injury = %s AND player_key IN ({placeholders})"
        " ORDER BY player_key, play_key",
        (True, *injured_ids),
    )
    for row in rows:
        by_player[row["player_key"]].append(row["play_key"])


def load_players(q, page):
    pattern = f"%{q}%"
    counts = query(
        "SELECT COUNT(DISTINCT player_key) AS total FROM play_features"
        " WHERE CAST(player_key AS CHAR) LIKE %s",
        (pattern,),
    )
    total = counts[0]["total"]
    total_pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
    page = min(page, max(1, total_pages))
    players = query(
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
    q = request.args.get("q", "").strip()
    search_type = request.args.get("type", "all").strip().lower()
    if search_type not in {key for key, _ in SEARCH_TYPES}:
        search_type = "all"
    page = max(1, request.args.get("page", 1, type=int))

    players, player_total, total_pages = None, 0, 0
    error, status = None, 200
    if q and search_type != "teams" and q.isascii() and q.isdecimal():
        try:
            players, player_total, total_pages, page = load_players(q, page)
            attach_injury_plays(players)
        except DatabaseError:
            error = "Player search is unavailable. Please try again later."
            status = 503

    return render_template(
        "search.html", q=q, search_type=search_type, page=page,
        search_types=SEARCH_TYPES, players=players, player_total=player_total,
        total_pages=total_pages, page_size=PAGE_SIZE, error=error,
        viewer_available="play_viewer.index" in current_app.view_functions,
    ), status
