from flask import Blueprint, render_template, request

from db import DatabaseError, query

bp = Blueprint("stadium_map", __name__)
NAV_TITLE = "Stadium Map"

MIN_INJURIES = 10
SIDES = {"Synthetic": "syn", "Natural": "nat"}
SURFACE_FILTERS = {"all": "All", "syn": "Syn", "nat": "Nat"}
ROOF_FILTERS = {"all": "All", "open": "Open", "dome": "Dome", "retractable": "Retr"}


def rate(injuries, games):
    return injuries / games if games else None


def load_teams():
    # Each team's injuries and games on its home surface type, all seasons.
    # Unknown-surface seasons never match the stadium's surface, so they drop out.
    return query(
        "SELECT s.team, s.stadium, s.city, s.lat, s.lon, s.surface, s.roof,"
        " COALESCE(SUM(l.injuries), 0) AS injuries, COALESCE(SUM(l.games), 0) AS games"
        " FROM stadiums s LEFT JOIN league_injury_rates l"
        " ON l.team = s.team AND l.surface = s.surface"
        " GROUP BY s.team, s.stadium, s.city, s.lat, s.lon, s.surface, s.roof"
        " ORDER BY s.stadium, s.team"
    )


def build_venues(rows):
    # Teams that share a stadium become one dot with pooled injuries and games
    venues = {}
    for r in rows:
        side = SIDES.get(r["surface"])
        if side is None:
            continue
        injuries, games = int(r["injuries"]), int(r["games"])
        v = venues.setdefault((r["stadium"], r["lat"], r["lon"]), {
            "stadium": r["stadium"], "city": r["city"], "lat": r["lat"], "lon": r["lon"],
            "surface": r["surface"], "side": side, "roof": r["roof"],
            "teams": [], "injuries": 0, "games": 0,
        })
        v["teams"].append(r["team"])
        v["injuries"] += injuries
        v["games"] += games
    out = list(venues.values())
    for v in out:
        v["rate"] = rate(v["injuries"], v["games"])
        v["few"] = v["injuries"] < MIN_INJURIES
    return out


def add_bins(venues):
    # Four color bins from quartiles of the real rates, so the legend isn't hardcoded
    rates = sorted(v["rate"] for v in venues if v["rate"] is not None)
    cuts = [rates[len(rates) * i // 4] for i in (1, 2, 3)] if len(rates) >= 4 else []
    for v in venues:
        v["bin"] = None if v["rate"] is None else sum(v["rate"] >= c for c in cuts)
    return cuts


def surface_means(venues):
    out = {}
    for side in SIDES.values():
        chosen = [v for v in venues if v["side"] == side and v["rate"] is not None]
        injuries = sum(v["injuries"] for v in chosen)
        out[side] = {
            "n": len(chosen),
            "injuries": injuries,
            "mean": sum(v["rate"] for v in chosen) / len(chosen) if chosen else None,
            "few": injuries < MIN_INJURIES,
        }
    return out


def pick(arg, allowed):
    value = request.args.get(arg, "all")
    return value if value in allowed else "all"


@bp.route("/map")
def index():
    surface = pick("surface", SURFACE_FILTERS)
    roof = pick("roof", ROOF_FILTERS)
    ctx = {
        "surface": surface, "roof": roof,
        "surface_filters": SURFACE_FILTERS, "roof_filters": ROOF_FILTERS,
        "min_injuries": MIN_INJURIES, "venues": [], "cuts": [], "means": None,
        "top5": [], "total": 0, "missing": 0, "empty": False, "error": None,
    }
    try:
        venues = build_venues(load_teams())
    except DatabaseError as e:
        ctx["error"] = f"Couldn't load the stadium data. {e}"
        return render_template("stadium_map.html", **ctx), 503
    if not venues:
        ctx["empty"] = True
        return render_template("stadium_map.html", **ctx)

    rated = [v for v in venues if v["rate"] is not None]
    ctx["cuts"] = add_bins(rated)  # bins use every venue so colors stay put when filtering
    ctx["total"] = len(venues)
    ctx["missing"] = len(venues) - len(rated)

    # The surface means follow the roof filter only, so both surfaces stay visible
    by_roof = [v for v in rated if roof == "all" or v["roof"] == roof]
    shown = [v for v in by_roof if surface == "all" or v["side"] == surface]
    ctx["means"] = surface_means(by_roof)
    ctx["venues"] = shown
    ctx["top5"] = sorted(shown, key=lambda v: v["rate"], reverse=True)[:5]
    return render_template("stadium_map.html", **ctx)
