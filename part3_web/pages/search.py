from flask import Blueprint, render_template, request

bp = Blueprint("search", __name__)
NAV_TITLE = "Search"

SEARCH_TYPES = (("all", "All"), ("players", "Players"), ("teams", "Teams"))


@bp.route("/search")
def index():
    q = request.args.get("q", "").strip()
    search_type = request.args.get("type", "all").strip().lower()
    if search_type not in {key for key, _ in SEARCH_TYPES}:
        search_type = "all"
    page = max(1, request.args.get("page", 1, type=int))

    return render_template(
        "search.html", q=q, search_type=search_type, page=page,
        search_types=SEARCH_TYPES,
    )
