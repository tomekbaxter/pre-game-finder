import datetime as dt
import time
import logging
import random
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.pool import NullPool
from streamlit.errors import StreamlitSecretNotFoundError
from sqlalchemy.engine import make_url

# ============================================================
# DESIGN TOKENS  (shared with the Underlying Stats dashboard)
# ============================================================

PAGE_BG = "#060A12"
SURFACE_1 = "#0E1626"
SURFACE_2 = "#172236"
SURFACE_3 = "#1F2C44"
BORDER = "#1F2B40"

TEXT_1 = "#E8ECF4"
TEXT_2 = "#93A0B8"
TEXT_3 = "#5F6E88"

HOME = "#4C8DFF"
AWAY = "#B8894A"
HOME_RGB = np.array([76, 141, 255])
AWAY_RGB = np.array([184, 137, 74])

# Reserved exclusively for value-vs-baseline scales. Nothing structural
# uses these, so a red cell always means "worse", never "away team".
GOOD_HEX = "#10B981"
BAD_HEX = "#EF4444"
GOOD = np.array([16, 185, 129])
BAD = np.array([239, 68, 68])
CELL_BASE = np.array([23, 34, 54])  # matches SURFACE_2

TZ = ZoneInfo("Europe/London")
FIXTURES_TTL = 180
# Standings and match stats change once a night: an hour keeps Supabase's disk IO budget
# for everything else (2026-12-17).
STANDINGS_TTL = 3600
MATCHSTATS_TTL = 3600

st.set_page_config(
    page_title="Pre-Game Finder",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    f"""
    <style>
    header[data-testid="stHeader"] {{ display: none; }}
    html, body, .stApp {{ background-color: {PAGE_BG}; color: {TEXT_1}; }}

    .block-container {{
        padding: 1rem 0.9rem 3rem 0.9rem !important;
        max-width: 1600px;
    }}
    h1, h2, h3 {{ color: {TEXT_1} !important; font-weight: 500 !important; }}

    div[data-testid="stDataFrame"] {{
        border: 1px solid {BORDER};
        border-radius: 10px;
        overflow: hidden;
    }}

    div[role="radiogroup"] {{ gap: 4px; flex-wrap: wrap; }}
    div[role="radiogroup"] label {{
        background: {SURFACE_1};
        border: 1px solid {BORDER};
        border-radius: 8px;
        padding: 6px 12px;
        margin: 0 !important;
    }}
    div[role="radiogroup"] label:hover {{ border-color: {HOME}; }}

    .stTextInput input,
    .stSelectbox div[data-baseweb="select"] > div {{
        background-color: {SURFACE_2} !important;
        color: {TEXT_1} !important;
        border: 1px solid {BORDER} !important;
        border-radius: 8px !important;
    }}

    div.stButton > button, div[data-testid="stDownloadButton"] > button {{
        border-radius: 8px;
        background-color: {SURFACE_2};
        color: {TEXT_1};
        border: 1px solid {BORDER};
    }}
    div.stButton > button:hover,
    div[data-testid="stDownloadButton"] > button:hover {{
        background-color: {SURFACE_3};
        border-color: {HOME};
        color: {HOME};
    }}

    @media (max-width: 768px) {{
        .block-container {{ padding: 0.6rem 0.4rem 2rem 0.4rem !important; }}
        div[role="radiogroup"] label {{ padding: 5px 9px; font-size: 0.8rem; }}
    }}
    </style>
    """,
    unsafe_allow_html=True,
)


# ============================================================
# CONNECTION
# ============================================================

LOGGER = logging.getLogger("pre_game_finder")


def _get_db_url() -> str:
    """Use the transaction-pooler URL configured in Streamlit secrets."""
    try:
        db_url = st.secrets.get("SUPABASE_DB_URL", "")
    except StreamlitSecretNotFoundError:
        st.error("Database configuration is missing. Set SUPABASE_DB_URL in Streamlit secrets.")
        st.stop()

    if not isinstance(db_url, str) or not db_url.strip():
        st.error("SUPABASE_DB_URL is missing or empty.")
        st.stop()

    db_url = db_url.strip()
    try:
        parsed = make_url(db_url)
        if not parsed.drivername.startswith("postgresql") or not parsed.host:
            raise ValueError("Expected a PostgreSQL connection URL with a hostname")
        if parsed.port != 6543:
            LOGGER.warning(
                "SUPABASE_DB_URL uses port %s; Supabase transaction pooler normally uses 6543. "
                "Confirm the port in your project's Connect dialog.", parsed.port
            )
    except (ValueError, TypeError) as exc:
        # Never print the URL: it contains the database password.
        LOGGER.error("Invalid SUPABASE_DB_URL configuration: %s", exc)
        st.error("Invalid database configuration. Check the Streamlit secrets URL format.")
        st.stop()
    return db_url


@st.cache_resource
def get_engine():
    """One short-lived client connection per query; Supavisor pools server connections."""
    return create_engine(
        _get_db_url(),
        poolclass=NullPool,
        connect_args={"sslmode": "require", "connect_timeout": 10},
        future=True,
    )


ENGINE = get_engine()


def read_sql(query, params=None) -> pd.DataFrame:
    """Ensure each read releases its connection, even on a query error."""
    with ENGINE.connect() as connection:
        return pd.read_sql(text(query) if isinstance(query, str) else query,
                           connection, params=params)


# ============================================================
# DATA
# ============================================================

@st.cache_data(ttl=60)
def get_last_refresh() -> str:
    try:
        df = read_sql('SELECT MAX(last_synced_at) AS last_synced_at FROM fixtures')
    except Exception:
        LOGGER.exception("Failed to read fixtures last_synced_at")
        return "Unavailable"

    if df.empty or pd.isna(df.loc[0, "last_synced_at"]):
        return "Unknown"

    ts = pd.to_datetime(df.loc[0, "last_synced_at"], errors="coerce")
    if pd.isna(ts):
        return "Unknown"
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return ts.tz_convert(TZ).strftime("%d/%m/%Y %H:%M")


FIXTURE_SELECT = """
    SELECT eventid, hometeam, awayteam, league, date, kickoff,
           home, draw, away, comopp, sodd,
           xgh, xga, esoth, esota, hcosod, acosod,
           homewin, drawwin, awaywin, score, value,
           "xconvh", "xconva"{extra}
    FROM fixtures
    WHERE date >= CURRENT_DATE
"""


# ============================================================
# COMPETITIONS (identical to the notifier: footypipe/competitions.py, results/standings.py)
# ============================================================

UNKNOWN_DATA_LEAGUE = "__unknown__"     # Supabase has no data_league column yet
CUP_KEYWORDS = [
    "cup", "copa", "coppa", "coupe", "taça", "taca", "pokal",
    "trophy", "shield", "super cup", "supercup", "league cup",
    "fa cup", "dfb pokal", "playoff", "play-offs", "play off",
    "knockout", "knock-out", "champions league", "europa league",
    "conference league", "libertadores", "sudamericana", "concacaf",
    "afc champions",
]
CROSS_RE = re.compile(
    r"\buefa\b|\binternational\b|\bfriendl|\bqual\b|qualif|olympic|asian games|\bconmebol\b|\bconcacaf\b|"
    r"\bcaf\b|\bafc\b|\bofc\b|\bcosafa\b|\bcecafa\b|\bwaff\b|\baff\b|\bsaff\b|euro(pean)? .*ch(\.|ampion)ship|"
    r"world cup|nations league|ch\.ship|\btournament\b|\binvitational\b|\bgames\b", re.I)


def is_cross(league) -> bool:
    """A cup, or a competition across leagues or countries."""
    name = str(league or "").strip().casefold()
    return any(k in name for k in CUP_KEYWORDS) or bool(CROSS_RE.search(name))


def comparable_only(df: pd.DataFrame) -> pd.DataFrame:
    """
    Drop cup / cross-competition fixtures without comparable data: the model gave them
    none (DataLeague empty). Until Supabase has the column, every cross fixture is dropped.
    """
    if df.empty or "League" not in df.columns:
        return df
    cross = df["League"].map(is_cross)
    dl = df["DataLeague"] if "DataLeague" in df.columns else pd.Series(UNKNOWN_DATA_LEAGUE, index=df.index)
    usable = dl.notna() & (dl != UNKNOWN_DATA_LEAGUE) & (dl.astype(str).str.len() > 0)
    return df[~cross | usable]


def new_season(dates_desc, gap_days: int = 50):
    """The first gap over 50 days, newest first, marks the season start (results/calc.py)."""
    if not dates_desc:
        return None
    last = dates_desc[0]
    for d in dates_desc[1:]:
        if (last - d).days > gap_days:
            return last
        last = d
    return dates_desc[-1]


SEASON_MIN_WEEKS = 4                 # no pre-game alert before week 4 of the season (2026-11-07)
SEASON_GAP_DAYS = 50


@st.cache_data(ttl=STANDINGS_TTL)
def load_season_dates(leagues: tuple) -> dict:
    """{league: distinct match dates before today, newest first}, last ~2 years (as the notifier's
    pregame.preload_season_dates)."""
    if not leagues:
        return {}
    today = datetime.now(TZ).date()
    m = read_sql(text("""
        SELECT DISTINCT "League", "Date" FROM matchstats
        WHERE "League" = ANY(:leagues) AND "Date" >= :since AND "Date" < :today
    """), params={"leagues": list(leagues), "since": today - dt.timedelta(days=800), "today": today})
    out = {}
    for league, g in m.groupby("League"):
        out[league] = sorted({pd.Timestamp(d).date() for d in g["Date"].dropna()}, reverse=True)
    return out


def season_week(dates_desc, fixture_date):
    """Weeks into the league's season (pregame_criteria.season_week): a fixture after a break of
    50+ days opens a new season (week 0); None without dates."""
    dates = [d for d in (dates_desc or []) if d < fixture_date]
    if not dates:
        return None
    if (fixture_date - dates[0]).days > SEASON_GAP_DAYS:
        return 0.0
    return (fixture_date - new_season(dates, SEASON_GAP_DAYS)).days / 7


THIN_MIN_GAMES = 3                   # the user's thin-data rule (2026-11-07): see thin_mask
THIN_DAYS = 90
THIN_H2H_DAYS = 30


@st.cache_data(ttl=STANDINGS_TTL)
def load_team_games(since: dt.date) -> dict:
    """{team key: [(date, opponent key)]}, every match since `since` in any competition (as the
    notifier's pregame.preload_team_games)."""
    m = read_sql(text("""SELECT "Date", "HomeTeam", "AwayTeam" FROM matchstats WHERE "Date" >= :since"""),
                 params={"since": since})
    out = {}
    for d, h, a in zip(m["Date"], m["HomeTeam"], m["AwayTeam"]):
        if pd.isna(d):
            continue
        d = pd.Timestamp(d).date()
        hk, ak = str(h or "").strip().lower(), str(a or "").strip().lower()
        out.setdefault(hk, []).append((d, ak))
        out.setdefault(ak, []).append((d, hk))
    return out


def team_history(rows: dict, fixture_date, team, other):
    """(games in the 90 days before the fixture, met `other` within 30 days)
    (pregame_criteria.team_history)."""
    me, them = str(team or "").strip().lower(), str(other or "").strip().lower()
    games, met = 0, False
    for d, opp in rows.get(me, ()):
        days = (fixture_date - d).days
        if 0 < days <= THIN_DAYS:
            games += 1
            met = met or (opp == them and days <= THIN_H2H_DAYS)
    return games, met


def thin_mask(df: pd.DataFrame) -> pd.Series:
    """True where either team has 0-2 games in 90 days, there is no common opponent and the teams
    have not met in 30 days (pregame_criteria.thin_blocks)."""
    if df.empty:
        return pd.Series(dtype=bool)
    days = pd.to_datetime(df["Date"], errors="coerce")
    first = days.min()
    if pd.isna(first):
        return pd.Series(False, index=df.index)
    rows = load_team_games(first.date() - dt.timedelta(days=THIN_DAYS))
    com = pd.to_numeric(df.get("ComOpp"), errors="coerce").fillna(0)
    out = []
    for d, h, a, c in zip(days, df["HomeTeam"], df["AwayTeam"], com):
        if pd.isna(d):
            out.append(False)
            continue
        hg, met_h = team_history(rows, d.date(), h, a)
        ag, met_a = team_history(rows, d.date(), a, h)
        out.append(min(hg, ag) < THIN_MIN_GAMES and c < 1 and not (met_h or met_a))
    return pd.Series(out, index=df.index, dtype=bool)


def season_weeks(df: pd.DataFrame) -> pd.Series:
    """Weeks into the data league's season for each fixture."""
    if df.empty:
        return pd.Series(dtype=float)
    dl = df["DataLeague"] if "DataLeague" in df.columns else df["League"]
    dl = dl.where(dl.notna() & (dl != UNKNOWN_DATA_LEAGUE), df["League"])
    dates = load_season_dates(tuple(sorted(set(dl.dropna()))))
    days = pd.to_datetime(df["Date"], errors="coerce")
    return pd.Series([season_week(dates.get(lg), d.date()) if pd.notna(d) else None
                      for lg, d in zip(dl, days)], index=df.index, dtype=float)


@st.cache_data(ttl=STANDINGS_TTL)
def load_league_tables(leagues: tuple) -> dict:
    """
    {league: {team: points, games, goals for / against, last played, group}} from the league's own
    matches this season, as the notifier's pregame.preload_league_tables builds them.
    """
    if not leagues:
        return {}
    today = datetime.now(TZ).date()
    m = read_sql(text("""
        SELECT DISTINCT ON ("EventID") "League", "Date", "HomeTeam", "AwayTeam", "HomeGoals", "AwayGoals"
        FROM matchstats WHERE "League" = ANY(:leagues) AND "Date" >= :since AND "Date" < :today
          AND "HomeGoals" IS NOT NULL AND "AwayGoals" IS NOT NULL
        ORDER BY "EventID", "Date"
    """), params={"leagues": list(leagues), "since": today - dt.timedelta(days=400), "today": today})
    tables = {}
    for league, g in m.groupby("League"):
        dates = sorted({pd.Timestamp(d).date() for d in g["Date"]})
        season = new_season(dates[::-1])
        teams, parent = {}, {}

        def find(t):
            while parent.setdefault(t, t) != t:
                parent[t] = parent[parent[t]]
                t = parent[t]
            return t

        for d, h, a, hg, ag in g[["Date", "HomeTeam", "AwayTeam", "HomeGoals", "AwayGoals"]].itertuples(index=False):
            d = pd.Timestamp(d).date()
            if d < season:
                continue
            for t, f, x in ((h, hg, ag), (a, ag, hg)):
                r = teams.setdefault(t, dict(pts=0, g=0, gf=0.0, ga=0.0, last=d))
                r["pts"] += 3 if f > x else 1 if f == x else 0
                r["g"] += 1
                r["gf"] += float(f)
                r["ga"] += float(x)
                r["last"] = max(r["last"], d)
            parent[find(h)] = find(a)
        for t, r in teams.items():
            r["group"] = find(t)
        tables[league] = teams
    return tables


def _read_fixtures_once() -> pd.DataFrame:
    """With odsrc (where the 1X2 price came from) once Supabase has the column; without it
    every price is Bet365's, as before 2026-11-27."""
    try:
        return read_sql(FIXTURE_SELECT.format(extra=", first_seen_at, data_league, odsrc"))
    except ProgrammingError as exc:
        sqlstate = getattr(getattr(exc, "orig", None), "pgcode", None)
        if sqlstate is None:
            sqlstate = getattr(getattr(exc, "orig", None), "sqlstate", None)
        if sqlstate != "42703":
            raise
    df = _read_fixtures_base()
    df["odsrc"] = None
    return df


def _read_fixtures_base() -> pd.DataFrame:
    """Only omit first_seen_at / data_league if PostgreSQL explicitly reports undefined column."""
    try:
        return read_sql(FIXTURE_SELECT.format(extra=", first_seen_at, data_league"))
    except ProgrammingError as exc:
        sqlstate = getattr(getattr(exc, "orig", None), "pgcode", None)
        if sqlstate is None:
            sqlstate = getattr(getattr(exc, "orig", None), "sqlstate", None)
        if sqlstate != "42703":
            raise
    try:
        df = read_sql(FIXTURE_SELECT.format(extra=", first_seen_at"))
        df["data_league"] = UNKNOWN_DATA_LEAGUE
        return df
    except ProgrammingError as exc:
        sqlstate = getattr(getattr(exc, "orig", None), "pgcode", None)
        if sqlstate is None:
            sqlstate = getattr(getattr(exc, "orig", None), "sqlstate", None)
        if sqlstate != "42703":  # undefined_column
            raise
        LOGGER.warning("first_seen_at is absent; Just Added will remain empty")
        df = read_sql(FIXTURE_SELECT.format(extra=""))
        df["first_seen_at"] = pd.NaT
        df["data_league"] = UNKNOWN_DATA_LEAGUE
        return df


def one_row_per_match(df: pd.DataFrame) -> pd.DataFrame:
    """BetsAPI sometimes lists one match under two EventIDs (e.g. Primavera 2 under 124xxxxx and
    135xxxxx). Keep one row per date + teams (2026-11-28, the user's rule): the one with Bet365's
    own price, then any Bet365 price, then any price, then the newest EventID. The Price column
    names the other EventID(s) so either can be found."""
    if df.empty:
        return df
    price = df["Price"].astype(str)
    rank = np.select([price.eq("Bet365") & df["Home"].fillna(0).gt(0),
                      price.str.startswith("Bet365") & df["Home"].fillna(0).gt(0),
                      df["Home"].fillna(0).gt(0)], [0, 1, 2], 3)
    key = df["Date"].astype(str) + "|" + df["HomeTeam"].astype(str) + "|" + df["AwayTeam"].astype(str)
    order = pd.DataFrame({"key": key, "rank": rank, "eid": pd.to_numeric(df["EventID"], errors="coerce")},
                         index=df.index).sort_values(["key", "rank", "eid"], ascending=[True, True, False])
    keep = order.drop_duplicates("key").index
    others = order.groupby("key")["eid"].apply(list)
    out = df.loc[keep].copy()
    for i in out.index:
        ids = [int(e) for e in others[key[i]] if pd.notna(e) and int(e) != int(out.at[i, "EventID"])]
        if ids:
            base = str(out.at[i, "Price"]).split(" (EventID")[0]
            out.at[i, "Price"] = f"{base} (also EventID {', '.join(map(str, ids))})"
    return out.sort_index()


@st.cache_data(ttl=FIXTURES_TTL)
def load_fixtures() -> pd.DataFrame:
    """
    Only a successful result is cached — st.cache_data stores return values,
    so anything returned on failure would be served to every visitor until
    the TTL expired. Raising instead leaves nothing cached, so the next
    refresh genuinely retries.
    """
    last = None
    for attempt in (1, 2, 3):
        try:
            df = _read_fixtures_once()
            break
        except OperationalError as exc:
            last = exc
            # Visible in Manage app -> logs, not to visitors.
            LOGGER.warning("Fixtures database attempt %s/3 failed (%s)",
                           attempt, type(exc).__name__, exc_info=True)
            if attempt < 3:
                time.sleep(1.5 * attempt + random.uniform(0, 0.5))
    else:
        raise last

    df = df.rename(columns={
        "eventid": "EventID", "hometeam": "HomeTeam", "awayteam": "AwayTeam",
        "league": "League", "date": "Date", "kickoff": "Kickoff",
        "home": "Home", "draw": "Draw", "away": "Away",
        "comopp": "ComOpp", "sodd": "SODD",
        "xgh": "XGH", "xga": "XGA", "esoth": "ESOTH", "esota": "ESOTA",
        "hcosod": "HCOSOD", "acosod": "ACOSOD",
        "homewin": "HomeWin%", "drawwin": "Draw%", "awaywin": "AwayWin%",
        "score": "Score", "value": "Value",
        "xconvh": "XConvH", "xconva": "XConvA",
        "first_seen_at": "FirstSeen", "data_league": "DataLeague",
    })
    # Price source (2026-11-27): Bet365, or the average of other bookmakers when BetsAPI has
    # no Bet365 1X2 for the game. Same flag as the Discord alert: check Bet365 before betting.
    src = df.pop("odsrc") if "odsrc" in df.columns else pd.Series(None, index=df.index, dtype=object)
    df["Price"] = src.where(src.notna() & (src != "Bet365"), "Bet365")
    # 'Bet365 (EventID n)' is Bet365's own price under a duplicate EventID of the same match: no flag.
    df.loc[~df["Price"].astype(str).str.startswith("Bet365"), "Price"] = "⚠️ " + df["Price"].astype(str)
    df = one_row_per_match(df)

    df["KickoffDT"] = pd.to_datetime(
        df["Date"].astype(str) + " " + df["Kickoff"].astype(str),
        errors="coerce",
    )

    # Age since the fixture first reached Supabase. Held in UTC because that
    # is what the sync writes; only the display converts to London.
    seen = pd.to_datetime(df["FirstSeen"], errors="coerce", utc=True)
    df["FirstSeen"] = seen
    df["AddedMins"] = (
        (pd.Timestamp.now(tz="UTC") - seen).dt.total_seconds() / 60.0
    )
    return df


@st.cache_data(ttl=STANDINGS_TTL)
def load_standings() -> pd.DataFrame:
    try:
        teams = read_sql(
            text(
                """
                SELECT "League", "TeamName", "StandingPosition",
                       "StandingPPG", "StandingGames"
                FROM list_of_teams
                WHERE "StandingGames" > 0
                  AND "StandingPosition" > 0
                  AND "StandingPPG" IS NOT NULL
                """
            ),
        )
    except Exception:
        LOGGER.exception("Failed to load league standings")
        raise

    if teams.empty:
        return teams

    for col in ("League", "TeamName"):
        teams[col] = teams[col].fillna("").astype(str).str.strip()
    for col in ("StandingPosition", "StandingPPG", "StandingGames"):
        teams[col] = pd.to_numeric(teams[col], errors="coerce")

    return teams.dropna(subset=["League", "TeamName", "StandingPosition",
                                "StandingPPG", "StandingGames"])


@st.cache_data(ttl=MATCHSTATS_TTL)
def load_recent_matchstats(days: int = 90) -> pd.DataFrame:
    """
    Cached. The original queried 90 days of matchstats inside the H2H filter
    on every rerun, so each click re-ran the whole thing.
    """
    cutoff = (datetime.now(TZ).date() - dt.timedelta(days=days))
    try:
        h2h = read_sql(
            text(
                """
                SELECT "HomeTeam", "AwayTeam", "Date",
                       "HomeGoals", "AwayGoals",
                       "HomeShots", "AwayShots",
                       "HomeShotsOn", "AwayShotsOn"
                FROM matchstats
                WHERE "Date" >= :cutoff
                """
            ),
            params={"cutoff": cutoff},
        )
    except Exception:
        LOGGER.exception("Failed to load recent matchstats")
        raise

    if h2h.empty:
        return h2h

    h2h["Date"] = pd.to_datetime(h2h["Date"], errors="coerce")
    stat_cols = ["HomeGoals", "AwayGoals", "HomeShots", "AwayShots",
                 "HomeShotsOn", "AwayShotsOn"]
    for c in stat_cols:
        h2h[c] = pd.to_numeric(h2h[c], errors="coerce")

    h2h = h2h.dropna(subset=["Date"] + stat_cols)
    if h2h.empty:
        return h2h

    # Sanity filters: shots must exceed goals, and enough shots to be real.
    total_goals = h2h["HomeGoals"] + h2h["AwayGoals"]
    total_shots = h2h["HomeShots"] + h2h["AwayShots"]
    total_sot = h2h["HomeShotsOn"] + h2h["AwayShotsOn"]
    copied = ((h2h["HomeShotsOn"] == h2h["HomeGoals"])
              & (h2h["AwayShotsOn"] == h2h["AwayGoals"]))   # SoT that only repeat the score
    h2h = h2h[(total_shots > total_goals)
              & (total_sot >= total_goals)
              & (total_shots >= 6)
              & ~copied].copy()
    if h2h.empty:
        return h2h

    # Vectorised pair key — the original used df.apply row-wise, twice.
    a = h2h["HomeTeam"].fillna("").astype(str).str.strip()
    b = h2h["AwayTeam"].fillna("").astype(str).str.strip()
    h2h["PairKey"] = np.where(a <= b, a + "||" + b, b + "||" + a)

    return (h2h.sort_values("Date", ascending=False)
               .drop_duplicates("PairKey", keep="first")
               .copy())


def add_standings(df: pd.DataFrame) -> pd.DataFrame:
    cols = ["Home St.Pos", "Away St.Pos", "Home St.PPG", "Away St.PPG",
            "Home St.Games", "Away St.Games"]
    # Copy before touching anything. The early-return paths previously wrote
    # columns onto the caller's frame, which on the empty path was the object
    # returned straight from the cached loader.
    df = df.copy()
    if df.empty:
        for c in cols:
            df[c] = pd.NA
        return df

    teams = load_standings()
    if teams.empty:
        for c in cols:
            df[c] = pd.NA
        return df

    for col in ("League", "HomeTeam", "AwayTeam"):
        df[col] = df[col].fillna("").astype(str).str.strip()

    for side in ("Home", "Away"):
        lookup = teams.rename(columns={
            "TeamName": f"{side}Team",
            "StandingPosition": f"{side} St.Pos",
            "StandingPPG": f"{side} St.PPG",
            "StandingGames": f"{side} St.Games",
        })
        df = df.drop(columns=[f"{side} St.Pos", f"{side} St.PPG",
                              f"{side} St.Games"], errors="ignore")
        df = df.merge(
            lookup[["League", f"{side}Team", f"{side} St.Pos",
                    f"{side} St.PPG", f"{side} St.Games"]],
            on=["League", f"{side}Team"], how="left",
        )

    for c in cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["Home St.PPG"] = df["Home St.PPG"].round(2)
    df["Away St.PPG"] = df["Away St.PPG"].round(2)
    return df


def apply_global_filters(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df.copy()

    now = datetime.now(TZ).replace(tzinfo=None)
    df = df.copy()

    for c in ("Home", "Draw", "Away"):
        df[c] = pd.to_numeric(df[c], errors="coerce")

    df = df.dropna(subset=["Home", "Draw", "Away"])
    df = df[(df["Home"] > 0) & (df["Draw"] > 0) & (df["Away"] > 0)]
    df = df[df["KickoffDT"].notna()]
    df = df[df["KickoffDT"] > now]
    return df.sort_values("KickoffDT")


# ============================================================
# SHARED FILTER HELPERS
# ============================================================

def tag_side(df: pd.DataFrame, is_home: pd.Series) -> pd.DataFrame:
    """
    Every filter identifies an advantaged side internally, but the original
    never surfaced it — a visitor saw a qualifying fixture without knowing
    which team the signal favoured. This writes it into shared columns.
    """
    df = df.copy()
    df["Side"] = np.where(is_home, "Home", "Away")
    df["Pick"] = np.where(is_home, df["HomeTeam"], df["AwayTeam"])
    df["AdvOdds"] = np.where(is_home, df["Home"], df["Away"]).astype(float)
    df["ImpliedProb"] = (1.0 / df["AdvOdds"] * 100).round(1)
    return df


def required_sodd(odds: pd.Series, floor: float, a: float, b: float) -> pd.Series:
    """
    The |SODD| a side needs at its price: max(floor, a - b * ln(odds)). Higher the
    shorter the odds, where the market already prices the favourite. Identical to
    required_sodd in the Discord notifier (footypipe/notify/pregame_criteria.py).
    """
    return np.maximum(floor, a - b * np.log(odds))


# ============================================================
# FILTERS
# ============================================================

# The dashboard's filter tabs also show games that nearly pass ("Near"); only "Alert" rows meet
# the notifier's thresholds, and only they count in the Alerts tab. Near-misses replayed
# Mar-Oct made far less than alerts (about break-even to +12%), so they are for watching, not betting.
NEAR_SODD = 0.85                    # share of the required SODD
NEAR_COSOD = 0.7                    # COSOD above +0.7 / below -0.7 (alert: 1.0)


def mark_status(df: pd.DataFrame, alert: pd.Series) -> pd.DataFrame:
    df["Status"] = np.where(alert, "Alert", "Near")
    return df


def filter_all(df: pd.DataFrame) -> pd.DataFrame:
    return df


def filter_sodd(df: pd.DataFrame) -> pd.DataFrame:
    # 2026-11-02: required |SODD| = max(3.5, 7.5 - 3.0 ln(odds)), odds 2.00 and up
    # (SODD itself recalculated the same day: 90 days, shrunk by shared opponents).
    FLOOR, A, B, MIN_ODDS = 3.5, 7.5, 3.0, 2.00
    if df.empty:
        return df

    df = df.copy()
    for c in ("SODD", "Home", "Away"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.dropna(subset=["SODD", "Home", "Away"])
    df = df[df["SODD"] != 0]
    if df.empty:
        return df

    df = tag_side(df, df["SODD"] > 0)
    df = df[df["AdvOdds"] >= MIN_ODDS]
    df["Signal"] = df["SODD"].abs().round(2)
    df["NeedsSODD"] = required_sodd(df["AdvOdds"], FLOOR, A, B).round(2)
    df = df[df["Signal"] >= NEAR_SODD * df["NeedsSODD"]].copy()
    return mark_status(df, df["Signal"] >= df["NeedsSODD"])


def filter_sodd_cosod(df: pd.DataFrame) -> pd.DataFrame:
    # 2026-11-02: required |SODD| = max(2.0, 11.5 - 8.5 ln(odds)), odds 2.00 and up,
    # with the favoured side's COSOD above +1.0 and the other side's below -1.0 (0.5 until 2026-11-04).
    FLOOR, A, B, MIN_ODDS, ADV_MIN, WEAK_MAX = 2.0, 11.5, 8.5, 2.00, 1.0, -1.0
    if df.empty:
        return df

    df = df.copy()
    required = ["SODD", "Home", "Away", "HCOSOD", "ACOSOD"]
    for c in required:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.dropna(subset=required)
    df = df[df["SODD"] != 0]
    if df.empty:
        return df

    is_home = df["SODD"] > 0
    cosod_adv = np.where(is_home, df["HCOSOD"], df["ACOSOD"])
    cosod_weak = np.where(is_home, df["ACOSOD"], df["HCOSOD"])
    df = df[(cosod_adv > NEAR_COSOD) & (cosod_weak < -NEAR_COSOD)]
    if df.empty:
        return df

    df = tag_side(df, df["SODD"] > 0)
    df = df[df["AdvOdds"] >= MIN_ODDS]
    df["Signal"] = df["SODD"].abs().round(2)
    df["NeedsSODD"] = required_sodd(df["AdvOdds"], FLOOR, A, B).round(2)
    df["COSOD Adv"] = np.where(df["Side"] == "Home",
                               df["HCOSOD"], df["ACOSOD"]).round(2)
    df["COSOD Opp"] = np.where(df["Side"] == "Home",
                               df["ACOSOD"], df["HCOSOD"]).round(2)
    df = df[df["Signal"] >= NEAR_SODD * df["NeedsSODD"]].copy()
    adv = np.where(df["Side"] == "Home", df["HCOSOD"], df["ACOSOD"])
    weak = np.where(df["Side"] == "Home", df["ACOSOD"], df["HCOSOD"])
    return mark_status(df, (df["Signal"] >= df["NeedsSODD"]) & (adv > ADV_MIN) & (weak < WEAK_MAX))


def poisson_win_pct(xgh: pd.Series, xga: pd.Series, max_goals: int = 15):
    """Home and away win % from two Poisson goal rates, as the pipeline's FixtureModel.poisson."""
    k = np.arange(max_goals + 1)
    fact = np.array([float(np.prod(np.arange(1, i + 1))) for i in k])
    def probs(lam):
        lam = np.clip(lam.to_numpy(dtype=float), 0, None)[:, None]
        return lam ** k * np.exp(-lam) / fact
    hp, ap = probs(xgh), probs(xga)
    grid = hp[:, :, None] * ap[:, None, :]                  # [fixture, home goals, away goals]
    home_mask = k[:, None] > k[None, :]
    hw = (grid * home_mask).sum(axis=(1, 2))
    aw = (grid * home_mask.T).sum(axis=(1, 2))
    total = grid.sum(axis=(1, 2))
    return (pd.Series(np.round(hw / total * 100, 2), index=xgh.index),
            pd.Series(np.round(aw / total * 100, 2), index=xgh.index))


def calibrated_value(df: pd.DataFrame, home_pct, away_pct, MIN_ODDS, MIN_EV, A, MODEL, SODD_W, MARKET, NEAR_EV):
    """
    The calibrated value rule shared by XWin % and xG / xSoT (identical to the notifier's
    xwin_true_prob): the model's chance, the bookmaker's (margin removed) and SODD combine into
        p_true = sigmoid(L + A + MODEL * (logit(p_model) - L) + SODD * sodd + MARKET * L)
    A side qualifies when p_true * odds - 1 >= MIN_EV at odds of MIN_ODDS or more.
    Returns rows with expected return >= NEAR_EV tagged with the better side, plus Model / Market /
    True %, Edge, and Status ("Alert" at MIN_EV, else "Near").
    """
    overround = 1 / df["Home"] + 1 / df["Draw"] + 1 / df["Away"]

    def true_prob(model_pct, odds, sodd_side):
        market = (1 / odds) / overround
        L = np.log(market / (1 - market))
        pm = (model_pct / 100).clip(0.01, 0.99)
        z = L + A + MODEL * (np.log(pm / (1 - pm)) - L) + SODD_W * sodd_side + MARKET * L
        return market, 1 / (1 + np.exp(-z))

    h_mkt, h_true = true_prob(home_pct, df["Home"], df["SODD"])
    a_mkt, a_true = true_prob(away_pct, df["Away"], -df["SODD"])
    h_ev, a_ev = h_true * df["Home"] - 1, a_true * df["Away"] - 1
    home_ok = (df["Home"] >= MIN_ODDS) & (h_ev >= NEAR_EV)
    away_ok = (df["Away"] >= MIN_ODDS) & (a_ev >= NEAR_EV)

    keep = home_ok | away_ok
    df = df[keep].copy()
    if df.empty:
        return df

    # Where both sides qualify, take the better expected return.
    prefer_home = home_ok[keep] & (~away_ok[keep] | (h_ev[keep] >= a_ev[keep]))
    df = tag_side(df, prefer_home)
    df["Model %"] = np.where(prefer_home, home_pct[keep], away_pct[keep]).round(1)
    df["Market %"] = (np.where(prefer_home, h_mkt[keep], a_mkt[keep]) * 100).round(1)
    df["True %"] = (np.where(prefer_home, h_true[keep], a_true[keep]) * 100).round(1)
    df["Edge"] = (np.where(prefer_home, h_ev[keep], a_ev[keep]) * 100).round(1)
    return mark_status(df, np.where(prefer_home, h_ev[keep], a_ev[keep]) >= MIN_EV)


def _priced(df: pd.DataFrame, required) -> pd.DataFrame:
    df = df.copy()
    for c in required:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.dropna(subset=required)
    return df[(df["Home"] > 1) & (df["Draw"] > 1) & (df["Away"] > 1)]


def filter_xg_xsot(df: pd.DataFrame) -> pd.DataFrame:
    """
    Shots value (2026-11-02), identical to the Discord notifier's XG rule. XGH / XGA are the
    shots-on-target view of the team ratings (expected goals built from shots on target, not
    goals). Their Poisson win chance goes through the same calibration as XWin %, with its own
    constants, and needs an expected return of at least +12% at odds of 2.00 or more.
    Replayed Mar-Oct out of sample: 183 bets, +39.1%, 7 of 8 months in profit.
    """
    MIN_ODDS, MIN_EV, NEAR_EV = 2.00, 0.12, 0.08
    A, MODEL, SODD_W, MARKET = 0.0954, 0.1553, 0.0282, 0.1195
    if df.empty:
        return df
    df = _priced(df, ["Home", "Draw", "Away", "XGH", "XGA", "SODD"])
    df = df[(df["XGH"] > 0) & (df["XGA"] > 0)]
    if df.empty:
        return df
    home_pct, away_pct = poisson_win_pct(df["XGH"], df["XGA"])
    out = calibrated_value(df, home_pct, away_pct, MIN_ODDS, MIN_EV, A, MODEL, SODD_W, MARKET, NEAR_EV)
    if not out.empty:
        out["xG Gap"] = (out["XGH"] - out["XGA"]).round(2)
    return out


def filter_xwin_percent(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calibrated value (2026-11-02), identical to the Discord notifier's XWIN rule
    (footypipe/notify/pregame_criteria.py). Win % now comes from team ratings; see
    calibrated_value for the formula.
    """
    MIN_ODDS, MIN_EV, NEAR_EV = 2.00, 0.10, 0.07
    A, MODEL, SODD_W, MARKET = 0.0991, 0.2229, 0.0299, 0.1171
    if df.empty:
        return df
    df = _priced(df, ["Home", "Draw", "Away", "HomeWin%", "AwayWin%", "SODD"])
    if df.empty:
        return df
    return calibrated_value(df, df["HomeWin%"], df["AwayWin%"], MIN_ODDS, MIN_EV, A, MODEL, SODD_W, MARKET, NEAR_EV)


def filter_head_to_head(df: pd.DataFrame) -> pd.DataFrame:
    # 2026-11-02 (identical to the Discord notifier): the last meeting within 60 days of the
    # fixture, and the underdog had more than twice and at least 3 more of the favourite's
    # shots on target. Meetings older than 60 days lost money; 1 v 0 or 3 v 1 is noise.
    MAX_AGE_DAYS, MIN_SOT_GAP = 60, 3
    if df.empty:
        return df

    h2h = load_recent_matchstats(MAX_AGE_DAYS + 5)       # fixtures run up to 5 days ahead
    if h2h.empty:
        return df.iloc[0:0]

    df = df.copy()
    a = df["HomeTeam"].fillna("").astype(str).str.strip()
    b = df["AwayTeam"].fillna("").astype(str).str.strip()
    df["PairKey"] = np.where(a <= b, a + "||" + b, b + "||" + a)

    df = df.merge(
        h2h[["PairKey", "HomeTeam", "AwayTeam", "HomeShotsOn",
             "AwayShotsOn", "Date"]].rename(columns={
                 "HomeTeam": "H2H_Home", "AwayTeam": "H2H_Away",
                 "HomeShotsOn": "H2H_HomeSoT", "AwayShotsOn": "H2H_AwaySoT",
                 "Date": "H2H_Date"}),
        on="PairKey", how="inner",
    )
    if df.empty:
        return df

    # The underdog by price is the side we test.
    df = df[df["Home"] != df["Away"]].copy()
    if df.empty:
        return df

    higher_is_home = df["Home"] > df["Away"]
    high_team = np.where(higher_is_home, df["HomeTeam"], df["AwayTeam"])
    low_team = np.where(higher_is_home, df["AwayTeam"], df["HomeTeam"])

    # Match the previous meeting's orientation to the current one.
    high_was_home = (df["H2H_Home"].values == high_team)
    orientation_ok = high_was_home | (df["H2H_Away"].values == high_team)
    low_matches = np.where(high_was_home,
                           df["H2H_Away"].values == low_team,
                           df["H2H_Home"].values == low_team)

    high_sot = np.where(high_was_home, df["H2H_HomeSoT"], df["H2H_AwaySoT"])
    low_sot = np.where(high_was_home, df["H2H_AwaySoT"], df["H2H_HomeSoT"])

    fixture_date = pd.to_datetime(df["KickoffDT"], errors="coerce").dt.normalize()
    recent = (fixture_date - pd.to_datetime(df["H2H_Date"], errors="coerce").dt.normalize()).dt.days <= MAX_AGE_DAYS
    keep = (orientation_ok & low_matches & (high_sot > 2 * low_sot)
            & (high_sot - low_sot >= MIN_SOT_GAP) & recent.values)
    df = df[keep].copy()
    if df.empty:
        return df

    df = tag_side(df, higher_is_home[keep])
    df["H2H SoT"] = [f"{int(h)}–{int(l)}" for h, l
                     in zip(high_sot[keep], low_sot[keep])]
    df["H2H Date"] = pd.to_datetime(
        df["H2H_Date"], errors="coerce").dt.strftime("%d/%m/%Y")
    return df


def filter_league_table(df: pd.DataFrame) -> pd.DataFrame:
    """
    2026-11-02, identical to the Discord notifier's LEAGUE rule: the market underdog is clearly
    the better side on this season's table. Its goal difference per game (shrunk towards 0 by K
    games) beats the favourite's by z >= MIN_Z (the gap over its uncertainty, so few games need a
    bigger gap); both teams in the same group, neither out for 3+ months; SODD agrees by MIN_SODD+.
    """
    K, SD_GD, MIN_Z, MIN_SODD, GAP_DAYS = 6.0, 1.8, 2.0, 0.5, 90
    if df.empty:
        return df
    df = df.copy()
    for c in ("Home", "Away", "SODD"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.dropna(subset=["Home", "Away", "SODD"])
    df = df[(df["Home"] > 1) & (df["Away"] > 1) & (df["Home"] != df["Away"])]
    if df.empty:
        return df
    data_league = df["DataLeague"].where(
        df["DataLeague"].notna() & (df["DataLeague"] != UNKNOWN_DATA_LEAGUE), df["League"])
    tables = load_league_tables(tuple(sorted(set(data_league.dropna()))))

    picks, zs, gds = [], [], []
    for (idx, r), lg in zip(df.iterrows(), data_league):
        table = tables.get(lg, {})
        h, a = table.get(r["HomeTeam"]), table.get(r["AwayTeam"])
        if not h or not a or h["group"] != a["group"]:
            picks.append(None); zs.append(None); gds.append(None); continue
        played = pd.Timestamp(r["KickoffDT"]).date() if pd.notna(r["KickoffDT"]) else None
        if played and any((played - t["last"]).days > GAP_DAYS for t in (h, a)):
            picks.append(None); zs.append(None); gds.append(None); continue
        home_dog = r["Home"] > r["Away"]
        me, them = (h, a) if home_dog else (a, h)
        gap = (me["gf"] - me["ga"]) / (me["g"] + K) - (them["gf"] - them["ga"]) / (them["g"] + K)
        z = gap / (SD_GD * np.sqrt(1 / (me["g"] + K) + 1 / (them["g"] + K)))
        sodd = r["SODD"] * (1 if home_dog else -1)
        ok = z >= MIN_Z and sodd >= MIN_SODD
        picks.append(home_dog if ok else None)
        zs.append(round(z, 2))
        gds.append(f"{int(me['gf'] - me['ga']):+d} in {me['g']} v {int(them['gf'] - them['ga']):+d} in {them['g']}")
    df["_pick"], df["Table z"], df["GD (games)"] = picks, zs, gds
    df = df[df["_pick"].notna()].copy()
    if df.empty:
        return df
    return tag_side(df, df["_pick"].astype(bool)).drop(columns="_pick")


# Adjustable lookback for the Just Added filter. Ordered, so the control is a
# select_slider rather than a dropdown — it reads as a scale.
ADDED_WINDOWS = {
    "15 min": 15,
    "30 min": 30,
    "1 hour": 60,
    "3 hours": 180,
    "6 hours": 360,
    "12 hours": 720,
    "24 hours": 1440,
}
# Starts at the widest setting, so the slider sits fully to the right and the
# tab opens showing everything added today rather than a narrow slice. Derived
# from the dict rather than hardcoded, so it stays right-anchored if the
# options change.
DEFAULT_ADDED_WINDOW = list(ADDED_WINDOWS)[-1]


def relative_age(minutes) -> str:
    """Compact age label: 8m, 3h 20m, 2d."""
    if minutes is None or pd.isna(minutes) or minutes < 0:
        return "—"
    minutes = int(minutes)
    if minutes < 60:
        return f"{minutes}m"
    if minutes < 1440:
        h, m = divmod(minutes, 60)
        return f"{h}h" if m == 0 else f"{h}h {m:02d}m"
    return f"{minutes // 1440}d"


def filter_recently_added(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fixtures whose odds first reached Supabase inside the chosen window.

    Uses first_seen_at, which the sync writes once on insert and never
    updates — so this tracks when a fixture appeared, not when its odds were
    last refreshed.
    """
    if df.empty:
        return df

    if "AddedMins" not in df.columns or df["AddedMins"].isna().all():
        # setup_fixtures.sql has not been run, or nothing has been inserted
        # since it was. Return empty rather than silently showing everything.
        return df.iloc[0:0]

    window = ADDED_WINDOWS[
        st.session_state.get("added_window", DEFAULT_ADDED_WINDOW)
    ]

    df = df[df["AddedMins"].notna() & (df["AddedMins"] <= window)].copy()
    if df.empty:
        return df

    df["Added"] = df["AddedMins"].map(relative_age)
    # Newest first here, unlike every other filter, which sorts by kickoff.
    return df.sort_values("AddedMins")


def same_base_only(df: pd.DataFrame) -> pd.DataFrame:
    """
    Drop cup / cross-competition fixtures between teams from different base leagues (the
    fixture uses the competition's own history: DataLeague is the competition itself).
    XWin %, xG / xSoT and League don't apply to them, as in the notifier.
    """
    if df.empty or "League" not in df.columns or "DataLeague" not in df.columns:
        return df
    own = df["League"].map(is_cross) & (df["DataLeague"].astype(str) == df["League"].astype(str))
    return df[~own]


NOT_ACROSS_LEAGUES = {"xG / xSoT", "XWin %", "League"}
NEEDS_COMPANY = {"H2H", "League"}
NOT_FOUR = {"SODD", "SODD + COSOD", "XWin %", "xG / xSoT"}
STAKE_UNITS = {1: 1, 2: 2, 3: 2, 4: 3}


def filter_alerts(df: pd.DataFrame) -> pd.DataFrame:
    """
    What the Discord notifier sends (footypipe/notify/pregame_criteria.evaluate_fixture):
    every filter's picks combined per fixture.
      - XWin %, xG / xSoT and League don't count in cup games between different base leagues;
      - filters that disagree on the side drop the fixture;
      - H2H or League alone is not enough: with either, at least two filters must pass;
      - stake: 1 filter 1u, 2-3 filters 2u, 4 or more 3u (SODD, SODD + COSOD, XWin % and
        xG / xSoT as an exact four count as three);
      - no alert in the first 4 weeks of the data league's season (2026-11-07);
      - no alert when either team has 0-2 games in 90 days with no common opponent and no
        meeting in the last 30 days (2026-11-07).
    """
    if df.empty:
        return df
    weeks = season_weeks(df)
    df = df[~(weeks < SEASON_MIN_WEEKS)]
    if df.empty:
        return df
    df = df[~thin_mask(df)]
    if df.empty:
        return df
    passes = {}                                   # EventID -> [(filter, side)]
    for name in SIGNAL_FILTERS:
        src = same_base_only(df) if name in NOT_ACROSS_LEAGUES else df
        try:
            out = FILTERS[name][0](src)
            if "Status" in out.columns:
                out = out[out["Status"] == "Alert"]             # near-misses never alert
        except Exception:
            LOGGER.exception("Alerts: filter %s failed", name)
            continue
        for eid, side in zip(out.get("EventID", []), out.get("Side", [])):
            passes.setdefault(eid, []).append((name, side))
    keep = {}
    for eid, ps in passes.items():
        sides = {s for _, s in ps}
        names = {n for n, _ in ps}
        if len(sides) > 1:
            continue
        if len(names) < 2 and names & NEEDS_COMPANY:
            continue
        n = 3 if names == NOT_FOUR else min(len(names), 4)
        keep[eid] = (sides.pop(), [n_ for n_ in SIGNAL_FILTERS if n_ in names], STAKE_UNITS[n])
    df = df[df["EventID"].isin(keep)].copy()
    if df.empty:
        return df
    df = tag_side(df, df["EventID"].map(lambda e: keep[e][0] == "Home"))
    df["Filters"] = df["EventID"].map(lambda e: ", ".join(keep[e][1]))
    df["Stake"] = df["EventID"].map(lambda e: f"{keep[e][2]}u")
    return df


SIGNAL_FILTERS = ["SODD", "SODD + COSOD", "xG / xSoT", "XWin %", "H2H", "League"]

FILTERS = {
    "All": (filter_all,
            "Every upcoming fixture with valid odds. No signal applied."),
    "Alerts": (filter_alerts,
               "Exactly what the Discord notifier sends: every filter combined. "
               "H2H or League alone is not enough, filters that disagree on the "
               "side drop the game, and in cup games between teams from "
               "different leagues XWin %, xG / xSoT and League don't count. "
               "No alerts in the first 4 weeks of a league's season (the model "
               "only uses this season's data), and none when either team has "
               "fewer than 3 games in 90 days unless they share an opponent or "
               "met in the last 30 days. "
               "Stake: 1 filter 1u, 2-3 filters 2u, 4 or more 3u."),
    "SODD": (filter_sodd,
             "A large shots-on-target differential against shared "
             "opponents at a bigger price: odds 2.00 or more, SODD of at least "
             "3.5 and more the shorter the price (5.4 at 2.00, 4.8 at 2.50). "
             "Also shows near misses (85% of that SODD) as Near."),
    "SODD + COSOD": (filter_sodd_cosod,
                     "The favoured side outperformed shared opponents (COSOD "
                     "of at least +1 a game) while the other underperformed them (at "
                     "least -1 a game), at odds 2.00 or more, with SODD of at least 2, more "
                     "the shorter the price (5.6 at 2.00, 3.7 at 2.50). Near: 85% of "
                     "that SODD, COSOD beyond ±0.7."),
    "xG / xSoT": (filter_xg_xsot,
                  "Value from the shots view: expected goals built from "
                  "shots on target, the bookmaker's chance and SODD combined "
                  "into a calibrated chance, with an expected return of at "
                  "least +12% at odds of 2.00 or more (no upper limit). Near: +8%."),
    "XWin %": (filter_xwin_percent,
               "Value from the team-rating model: its win chance, the "
               "bookmaker's and SODD combined into a calibrated chance, with "
               "an expected return of at least +10% at odds of 2.00 or more "
               "(no upper limit). Near: +7%."),
    "H2H": (filter_head_to_head,
            "The higher-priced side had more than twice, and at least 3 more, "
            "of its opponent's shots on target when these two last met, within "
            "60 days. No odds limits."),
    "League": (filter_league_table,
               "The market underdog is clearly the better side on this "
               "season's table: its goal difference per game beats the "
               "favourite's by z of 2 or more (allowing for games played), "
               "same group, and SODD agrees. A handful of games a month."),
    "Just Added": (filter_recently_added,
                   "Fixtures whose odds first appeared in the database inside "
                   "the chosen window, newest first. Tracks when a fixture "
                   "was added, not when its odds were last refreshed."),
}


# ============================================================
# PRESENTATION
# ============================================================

GLOSSARY = [
    ("Added", "How long ago this fixture first appeared in the database."),
    ("Side / Pick", "Which team the selected filter favours."),
    ("Status", "Alert: meets the notifier's threshold (it counts in the Alerts tab). "
               "Near: close but below it. Near misses replayed far weaker than alerts, so "
               "they are for watching, not betting."),
    ("Adv Odds", "Decimal odds on the favoured side."),
    ("Implied %", "Probability implied by those odds."),
    ("Signal", "Strength of the filter's signal. Meaning varies by filter."),
    ("Needs SODD", "SODD filters: the SODD this price requires. It rises as "
                   "the odds shorten, because the market prices favourites well."),
    ("SODD", "Shots-on-target differential against shared opponents over "
             "the last 90 days, recent games counting most, scaled down when "
             "there are few shared opponents (one keeps a third, five keep "
             "71%). Positive favours the home side."),
    ("HCOSOD / ACOSOD", "Each side's own shots-on-target differential "
                        "against those shared opponents."),
    ("XGH / XGA", "Expected goals, home and away, from the team ratings' "
                  "shots-on-target view (what the shots say, not the goals)."),
    ("ESOTH / ESOTA", "Expected shots on target, home and away."),
    ("St.Pos / St.PPG", "League position and points per game."),
    ("Table z / GD (games)", "League filter: how clearly the underdog is the better side on "
                             "goal difference per game, allowing for games played (2+ "
                             "qualifies), and both teams' goal difference and games."),
    ("Model % vs Market %", "The model's win probability (XWin %: team ratings; "
                            "xG / xSoT: the shots view) against the bookmaker's, "
                            "with the margin removed."),
    ("True %", "XWin % and xG / xSoT: the calibrated chance, combining the model, the "
               "bookmaker and SODD, and correcting for long odds being worse "
               "value than they look."),
    ("Edge", "XWin % and xG / xSoT: the expected return at this price from "
             "the True %, in percent. XWin % needs +10%, xG / xSoT +12%."),
]


def render_help(active: str):
    with st.expander("How this filter works, and what the columns mean"):
        st.markdown(
            f'<div style="font-size:13px;color:{TEXT_1};margin-bottom:10px;">'
            f"<b>{active}</b> — <span style='color:{TEXT_2};'>"
            f"{FILTERS[active][1]}</span></div>"
            f'<div style="font-size:13px;color:{TEXT_2};line-height:1.7;">'
            + "".join(
                f'<div><span style="color:{TEXT_1};">{t}</span> — {d}</div>'
                for t, d in GLOSSARY
            )
            + f'<div style="margin-top:10px;color:{TEXT_3};">'
              f"Home-vs-away differentials (SODD, ESOT Gap, xG Gap) are shaded "
              f'<span style="color:{HOME};">blue</span> when they favour the '
              f'home side and <span style="color:{AWAY};">gold</span> when '
              f"they favour the away side; Side and Pick use the same colours. "
              f"Other signed columns are shaded "
              f'<span style="color:{GOOD_HEX};">green</span> for large '
              f'positive values and <span style="color:{BAD_HEX};">red</span> '
              f"for large negative ones. Zero is left uncoloured, and the "
              f"shade shows how pronounced the value is. Intensity is set "
              f"against the spread of that column across every upcoming "
              f"fixture, so the same value always reads the same shade.</div></div>",
            unsafe_allow_html=True,
        )


def scale_colour(value, avg, higher_is_better=True) -> str:
    """Colour by proportional deviation from a non-zero baseline."""
    try:
        value, avg = float(value), float(avg)
        if avg == 0 or pd.isna(value) or pd.isna(avg):
            return ""
        return _tint((value - avg) / abs(avg), higher_is_better)
    except (TypeError, ValueError):
        return ""


def signed_colour(value, scale, higher_is_better=True) -> str:
    """
    Colour a value where zero is neutral rather than a baseline ratio.
    SODD, edges and gaps are all signed quantities — measuring them as a
    deviation from 1.0 would paint a neutral zero bright red.
    """
    try:
        value = float(value)
        if pd.isna(value) or scale == 0:
            return ""
        return _tint(value / scale, higher_is_better)
    except (TypeError, ValueError):
        return ""


def side_colour(value, scale) -> str:
    """
    Home-minus-away differentials (SODD, ESOT Gap, xG Gap): the sign says
    which side is favoured, so positive tints toward the home blue and
    negative toward the away gold, with zero uncoloured. Intensity is the
    same size scale as the signed columns.
    """
    try:
        value = float(value)
        if pd.isna(value) or scale == 0 or value == 0:
            return ""
        norm = value / scale
        return _paint(float(np.tanh(abs(norm) * 1.2)), HOME_RGB if norm > 0 else AWAY_RGB)
    except (TypeError, ValueError):
        return ""


def _tint(norm: float, higher_is_better: bool) -> str:
    good = norm > 0 if higher_is_better else norm < 0
    return _paint(float(np.tanh(abs(norm) * 1.2)), GOOD if good else BAD)


def _paint(intensity: float, target) -> str:
    rgb = np.clip(CELL_BASE + (target - CELL_BASE) * intensity, 0, 255).astype(int)
    lum = 0.299 * rgb[0] + 0.587 * rgb[1] + 0.114 * rgb[2]
    fg = PAGE_BG if lum > 140 else TEXT_1
    return f"background-color:rgb({rgb[0]},{rgb[1]},{rgb[2]});color:{fg};"


CORE_COLS = ["EventID", "Date", "Kickoff", "HomeTeam", "AwayTeam", "League",
             "Home", "Draw", "Away", "Price"]
SIGNAL_COLS = ["Added", "Side", "Pick", "AdvOdds", "Implied %", "Status", "Stake", "Filters", "Signal", "NeedsSODD",
               "Model %", "Market %", "True %", "Edge", "COSOD Adv", "COSOD Opp",
               "ESOT Gap", "xG Gap", "H2H SoT", "H2H Date",
               "Pos Gap", "PPG Ratio", "Table z", "GD (games)"]
DETAIL_COLS = ["ComOpp", "SODD", "HCOSOD", "ACOSOD",
               "Home St.Pos", "Away St.Pos", "Home St.PPG", "Away St.PPG",
               "XGH", "XGA", "ESOTH", "ESOTA", "XConvH", "XConvA",
               "HomeWin%", "Draw%", "AwayWin%"]

# Signed fields: zero is neutral, large positive tints green, large negative
# tints red. The intensity scale for each is derived from the spread of that
# field across all upcoming fixtures rather than a hardcoded constant, so a
# given value always reads the same shade no matter which filter is active.
SIGNED_FIELDS = [
    "SODD", "COSOD Adv", "COSOD Opp", "ESOT Gap", "xG Gap",
    "Edge", "Signal", "Pos Gap",
]

# Of those, the home-minus-away differentials: their sign is a side, not a
# good/bad judgement, so they use the home blue / away gold instead.
SIDE_FIELDS = {"SODD", "ESOT Gap", "xG Gap"}

# How to reconstruct each field's distribution from the full fixture set.
# Several of these columns only exist after a filter runs, so their scale is
# computed from the underlying inputs instead.
SCALE_SOURCES = {
    "SODD": lambda d: d.get("SODD"),
    "Signal": lambda d: d.get("SODD"),
    "COSOD Adv": lambda d: _pool(d, ["HCOSOD", "ACOSOD"]),
    "COSOD Opp": lambda d: _pool(d, ["HCOSOD", "ACOSOD"]),
    "ESOT Gap": lambda d: _gap(d, "ESOTH", "ESOTA"),
    "xG Gap": lambda d: _gap(d, "XGH", "XGA"),
    "Pos Gap": lambda d: _gap(d, "Home St.Pos", "Away St.Pos"),
    "Edge": lambda d: _edge_spread(d),
}

DEFAULT_SCALES = {
    "SODD": 4.0, "Signal": 4.0, "COSOD Adv": 1.5, "COSOD Opp": 1.5,
    "ESOT Gap": 3.0, "xG Gap": 1.0, "Pos Gap": 8.0, "Edge": 15.0,
}


def _pool(d: pd.DataFrame, cols: list[str]) -> pd.Series | None:
    present = [c for c in cols if c in d.columns]
    if not present:
        return None
    return pd.concat([pd.to_numeric(d[c], errors="coerce") for c in present],
                     ignore_index=True)


def _gap(d: pd.DataFrame, a: str, b: str) -> pd.Series | None:
    if a not in d.columns or b not in d.columns:
        return None
    return (pd.to_numeric(d[a], errors="coerce")
            - pd.to_numeric(d[b], errors="coerce"))


def _edge_spread(d: pd.DataFrame) -> pd.Series | None:
    need = ["Home", "Draw", "Away", "HomeWin%", "AwayWin%"]
    if any(c not in d.columns for c in need):
        return None
    o = {c: pd.to_numeric(d[c], errors="coerce") for c in need}
    overround = 1 / o["Home"] + 1 / o["Draw"] + 1 / o["Away"]
    home = o["HomeWin%"] - (1 / o["Home"]) / overround * 100
    away = o["AwayWin%"] - (1 / o["Away"]) / overround * 100
    return pd.concat([home, away], ignore_index=True)


def compute_scales(base: pd.DataFrame) -> dict:
    """
    One scale per field, taken as the 90th percentile of absolute values so a
    handful of outliers can't wash the whole column to full saturation.
    """
    scales = {}
    for field in SIGNED_FIELDS:
        fallback = DEFAULT_SCALES.get(field, 1.0)
        source = SCALE_SOURCES.get(field)
        series = source(base) if (source and not base.empty) else None

        if series is None:
            scales[field] = fallback
            continue

        values = pd.to_numeric(series, errors="coerce").abs().dropna()
        values = values[values > 0]
        if len(values) < 5:
            scales[field] = fallback
            continue

        scale = float(values.quantile(0.90))
        scales[field] = scale if scale > 0 else fallback

    return scales


# Ratio fields are tinted by proportional deviation from a fixed baseline.
RATIO_FIELDS = {"PPG Ratio": 1.0}


def build_view(df: pd.DataFrame, show_detail: bool) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=CORE_COLS)

    df = df.copy()
    df["Date"] = df["KickoffDT"].dt.strftime("%d/%m")
    df["Kickoff"] = df["KickoffDT"].dt.strftime("%H:%M")
    if "ImpliedProb" in df.columns:
        df["Implied %"] = df["ImpliedProb"]
    if "AdvOdds" in df.columns:
        df["AdvOdds"] = pd.to_numeric(df["AdvOdds"], errors="coerce").round(2)

    present_signal = [c for c in SIGNAL_COLS if c in df.columns]
    cols = CORE_COLS + present_signal
    if show_detail:
        cols += [c for c in DETAIL_COLS if c in df.columns and c not in cols]

    return df.reindex(columns=cols)


def style_view(view: pd.DataFrame, scales: dict):
    numeric = list(view.select_dtypes(include="number").columns)
    styler = view.style
    if numeric:
        styler = styler.format(precision=2, na_rep="—", subset=numeric)

    for col in SIGNED_FIELDS:
        if col not in view.columns:
            continue
        colour = side_colour if col in SIDE_FIELDS else (
            lambda v, s: signed_colour(v, s, True))
        styler = styler.map(
            lambda v, s=scales.get(col, 1.0), f=colour: f(v, s),
            subset=[col],
        )

    # Side and Pick name the favoured team: text in that side's colour.
    side_cols = [c for c in ("Side", "Pick") if c in view.columns]
    if "Side" in view.columns and side_cols:
        def side_text(row):
            colour = HOME if row["Side"] == "Home" else AWAY if row["Side"] == "Away" else None
            return [f"color:{colour};font-weight:500;" if colour else "" for _ in side_cols]
        styler = styler.apply(side_text, axis=1, subset=side_cols)

    for col, baseline in RATIO_FIELDS.items():
        if col not in view.columns:
            continue
        styler = styler.map(
            lambda v, b=baseline: scale_colour(v, b, True), subset=[col],
        )

    return styler


# ============================================================
# APP
# ============================================================

st.markdown(
    f'<h2 style="font-size:22px;margin:0 0 2px 0;">Pre-game finder</h2>'
    f'<div style="font-size:13px;color:{TEXT_3};margin-bottom:14px;">'
    f"Upcoming fixtures screened against a set of statistical filters. "
    f"Read-only, updated automatically.</div>",
    unsafe_allow_html=True,
)

# Every widget below carries an explicit key. Streamlit identifies unkeyed
# widgets by hashing their parameters and position, so any churn in either
# silently resets their state — which is what made the column toggle appear
# to stop working after a while.
FILTER_KEYS = list(FILTERS.keys())

st.session_state.setdefault("active_filter", FILTER_KEYS[0])
st.session_state.setdefault("show_all_columns", False)

# Guard against a stale filter name persisting in session state across a
# deploy that renamed or removed one.
if st.session_state["active_filter"] not in FILTERS:
    st.session_state["active_filter"] = FILTER_KEYS[0]

sel_col, tog_col, reset_col = st.columns([6, 1.4, 1])

with sel_col:
    active = st.radio(
        "Filter", FILTER_KEYS, horizontal=True,
        label_visibility="collapsed", key="active_filter",
    )

with tog_col:
    show_detail = st.toggle("All columns", key="show_all_columns")

with reset_col:
    if st.button("Reset", key="reset_view", help="Clear filter and view state"):
        for k in ("active_filter", "show_all_columns", "added_window"):
            st.session_state.pop(k, None)
        st.rerun()

# Only rendered for Just Added. The filter reads the value from session state
# rather than taking it as an argument, so every filter keeps one signature.
st.session_state.setdefault("added_window", DEFAULT_ADDED_WINDOW)
if active == "Just Added":
    win_col, _ = st.columns([2, 3])
    with win_col:
        st.select_slider(
            "Added within", options=list(ADDED_WINDOWS),
            key="added_window", label_visibility="collapsed",
        )

with st.spinner("Loading fixtures…"):
    try:
        fixtures = load_fixtures()
    except Exception as exc:
        LOGGER.exception("Fixtures query failed after retries")
        st.error(
            "Fixtures are temporarily unavailable. The database error has been "
            "recorded in the Streamlit app logs. Try again shortly."
        )
        st.caption(f"Error type: {type(exc).__name__}. No failed fixture result was cached.")
        st.stop()

    try:
        base = add_standings(apply_global_filters(fixtures))
    except Exception:
        LOGGER.exception("Failed to load supplementary standings")
        st.warning("League standings are temporarily unavailable; league filters may show no results.")
        base = apply_global_filters(fixtures)
    scales = compute_scales(base)
    try:
        # Cup / cross-competition games without comparable data: no signal filter applies.
        source = base if active in ("All", "Just Added") else comparable_only(base)
        # Cup games between teams from different base leagues: the model and table filters don't apply.
        if active in NOT_ACROSS_LEAGUES:
            source = same_base_only(source)
        result = FILTERS[active][0](source)
    except Exception:
        LOGGER.exception("Failed to apply filter %s", active)
        st.error("Could not load data for this filter. Please try again later.")
        st.stop()

st.markdown(
    f'<div style="font-size:15px;color:{TEXT_1};margin:2px 0 6px;">'
    f"{len(result)} fixture{'s' if len(result) != 1 else ''} "
    f'<span style="color:{TEXT_3};">· {active}'
    f'{" · last " + st.session_state["added_window"] if active == "Just Added" else ""}'
    f'{" · all columns" if show_detail else ""}</span></div>',
    unsafe_allow_html=True,
)

render_help(active)

view = build_view(result, show_detail)

if view.empty:
    if active == "Just Added":
        st.info(
            f"No fixtures added in the last "
            f"{st.session_state['added_window']}. Widen the window, or check "
            f"back after the next odds refresh."
        )
    else:
        st.info(
            f"No fixtures currently match the {active} filter. "
            "Try another filter, or check back after the next odds refresh."
        )
else:
    # The key changes with filter and column mode, so the table is a fresh
    # widget per configuration. Without this, a sort applied under one column
    # set carried into another and the table looked frozen.
    st.dataframe(
        style_view(view, scales),
        width="stretch",
        height=min(620, 40 * len(view) + 60),
        hide_index=True,
        key=f"table__{active}__{'full' if show_detail else 'compact'}",
    )

    # Date only, not date-and-minute. A filename containing the current minute
    # changed this widget's identity every 60 seconds, forcing a needless
    # re-render of everything below it.
    slug = active.lower().replace(" ", "_").replace("/", "").replace("%", "pct")
    st.download_button(
        "Export CSV",
        data=view.to_csv(index=False).encode("utf-8"),
        file_name=(f"pre_game_finder_{slug}_"
                   f"{datetime.now(TZ).strftime('%Y%m%d')}.csv"),
        mime="text/csv",
        key=f"export__{active}__{'full' if show_detail else 'compact'}",
    )

st.markdown(
    f'<div style="margin-top:1.4rem;padding-top:0.8rem;'
    f"border-top:1px solid {BORDER};color:{TEXT_3};font-size:12px;"
    f'text-align:center;">Fixture data last refreshed '
    f"<span style='color:{TEXT_2};'>{get_last_refresh()}</span> "
    f"London time</div>",
    unsafe_allow_html=True,
)
