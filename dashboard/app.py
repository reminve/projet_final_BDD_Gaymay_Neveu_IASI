import os
from contextlib import closing
from datetime import timedelta

import pandas as pd
import plotly.express as px
import psycopg2
import redis
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

DAILY_METRICS = {
    "Température moyenne": ("temp_mean", "°C"),
    "Température minimale": ("temp_min", "°C"),
    "Température maximale": ("temp_max", "°C"),
    "Pluie": ("rain", "mm"),
    "Neige": ("snow", "cm"),
    "Vitesse maximale du vent": ("wind_speed", "km/h"),
}
STATION_COLORS = {
    "Paris": "#f08a5d",
    "Lille": "#54b8a6",
    "Clermont-Ferrand": "#7595e8",
    "Marseille": "#e6bf58",
    "Brest": "#5fa4c4",
    "Strasbourg": "#bd82cf",
    "Toulouse": "#e56b79",
}
STATION_COORDS = {
    "paris": (48.8566, 2.3522),
    "lille": (50.6339, 3.0551),
    "clermont_ferrand": (45.7797, 3.0868),
    "marseille": (43.2970, 5.3811),
    "brest": (48.3903, -4.4863),
    "strasbourg": (48.5839, 7.7455),
    "toulouse": (43.6043, 1.4437),
}
TEMPERATURE_SCALE = ["#5574c5", "#71b5c5", "#9dca9a", "#e5c363", "#e77855"]
WIND_SCALE = ["#b8e3f0", "#5ba2bb", "#225e79"]

st.set_page_config(
    page_title="Observations météo",
    page_icon="M",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    :root {
        --ink: #f2f2f2;
        --muted: #a0a0a0;
        --paper: #000000;
        --line: #303030;
    }
    .stApp {
        background: var(--paper);
        color: var(--ink);
    }
    [data-testid="stHeader"] { background: #000; }
    [data-testid="stSidebar"] { background: #000; border-right: 1px solid #252525; }
    [data-testid="stSidebar"] * { color: var(--ink); }
    .block-container { max-width: 1320px; padding-top: 2rem; padding-bottom: 4rem; }
    h1, h2, h3 { color: var(--ink); font-family: Georgia, "Times New Roman", serif; }
    .hero {
        padding: .5rem 0 1.4rem;
        margin: 0 0 1.5rem;
        border-bottom: 1px solid var(--line);
    }
    .hero-kicker, .eyebrow {
        color: #a0a0a0;
        font: 500 .72rem/1.5 "Courier New", monospace;
        letter-spacing: .1em;
        text-transform: uppercase;
    }
    .hero h1 {
        margin: .45rem 0 .35rem;
        color: var(--ink);
        font-size: clamp(2rem, 4vw, 3rem);
        letter-spacing: -.025em;
        line-height: 1.1;
    }
    .hero p {
        max-width: 45rem;
        margin: .5rem 0 0;
        color: var(--muted);
        font-size: .95rem;
    }
    [data-testid="stMetric"] {
        padding: .9rem 1rem;
        border: 1px solid var(--line);
        border-radius: 4px;
        background: #0a0a0a;
    }
    [data-testid="stMetricLabel"] { color: var(--muted); }
    [data-testid="stMetricValue"] { color: var(--ink); font-family: Georgia, serif; }
    .section-note { color: var(--muted); font-size: .92rem; }
    div[data-testid="stDataFrame"] { border: 1px solid var(--line); border-radius: 4px; }
    [data-testid="stPlotlyChart"] { border: 1px solid #202020; }
    [data-testid="stSidebar"] [data-baseweb="select"] > div {
        background: #111 !important;
        border-color: #444 !important;
    }
    [data-testid="stSidebar"] [data-baseweb="select"] * {
        color: #f2f2f2 !important;
    }
    [data-testid="stSidebar"] [data-tag] {
        background: #303030 !important;
        border: 1px solid #555 !important;
    }
    [data-testid="stSidebar"] [data-tag] * { color: #fff !important; }
    [data-baseweb="popover"] {
        background: #111 !important;
        border: 1px solid #444 !important;
    }
    [data-baseweb="popover"] [role="option"] {
        background: #111 !important;
        color: #f2f2f2 !important;
    }
    [data-baseweb="popover"] [role="option"]:hover {
        background: #303030 !important;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def postgres_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "meteodb"),
        user=os.getenv("POSTGRES_USER", "meteo"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me"),
        connect_timeout=5,
    )


@st.cache_data(ttl=60)
def load_station_options():
    with closing(postgres_connection()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT s.station_id, s.name
                FROM stations AS s
                WHERE EXISTS (
                    SELECT 1 FROM weather_daily AS d WHERE d.station_id = s.station_id
                )
                ORDER BY s.name
                """
            )
            return cursor.fetchall()


@st.cache_data(ttl=60)
def load_history(start_day, end_day, station_ids):
    with closing(postgres_connection()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT s.name, s.latitude, s.longitude, d.day, d.temp_min, d.temp_max, d.temp_mean,
                       d.rain, d.snow, d.wind_speed, d.wind_dir,
                       d.daylight, d.sunshine, d.night
                FROM weather_daily AS d
                JOIN stations AS s USING (station_id)
                WHERE d.day BETWEEN %s AND %s
                  AND d.station_id = ANY(%s)
                ORDER BY d.day, s.name
                """,
                (start_day, end_day, list(station_ids)),
            )
            rows = cursor.fetchall()
            columns = [column.name for column in cursor.description]
    return pd.DataFrame(rows, columns=columns)


@st.cache_data(ttl=60)
def load_history_bounds():
    with closing(postgres_connection()) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT MIN(day), MAX(day) FROM weather_daily")
            return cursor.fetchone()


def load_redis_snapshot():
    client = redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    )
    try:
        station_ids = sorted(client.smembers("meteo:stations"))
        pipeline = client.pipeline(transaction=False)
        for station_id in station_ids:
            pipeline.hgetall(f"meteo:latest:{station_id}")
        values = [value for value in pipeline.execute() if value]
        temperature_ranking = client.zrevrange(
            "meteo:ranking:temp", 0, -1, withscores=True
        )
        wind_ranking = client.zrevrange(
            "meteo:ranking:wind", 0, -1, withscores=True
        )
    finally:
        client.close()

    current = pd.DataFrame(values)
    if not current.empty:
        for field in ("temperature", "humidity", "wind_speed"):
            current[field] = pd.to_numeric(current[field], errors="coerce")
        current["measured_at"] = pd.to_datetime(current["measured_at"], utc=True, errors="coerce")
        current["updated_at"] = pd.to_datetime(current["updated_at"], utc=True, errors="coerce")
    return current, temperature_ranking, wind_ranking


def build_france_map(df, color_col, color_label, color_scale, hover_data, text_col):
    fig = px.scatter_geo(
        df,
        lat="latitude",
        lon="longitude",
        color=color_col,
        text=text_col,
        hover_name="name",
        hover_data=hover_data,
        color_continuous_scale=color_scale,
        labels={color_col: color_label},
    )
    fig.update_traces(
        marker={"size": 15, "line": {"width": 1.5, "color": "#ffffff"}},
        textposition="top center",
        textfont={"size": 11, "color": "#f2f2f2"},
    )
    fig.update_geos(
        resolution=50,
        scope="europe",
        showcountries=True,
        countrycolor="#444444",
        showcoastlines=True,
        coastlinecolor="#555555",
        showland=True,
        landcolor="#141414",
        showocean=True,
        oceancolor="#050505",
        bgcolor="rgba(0,0,0,0)",
        lataxis_range=[41.2, 51.8],
        lonaxis_range=[-5.6, 9.8],
    )
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        margin={"l": 0, "r": 0, "t": 12, "b": 0},
        height=400,
        coloraxis_colorbar={"title": color_label, "thickness": 12},
    )
    return fig


def show_hero(section):
    st.markdown(
        f"""
        <section class="hero">
            <div class="hero-kicker">Observations météo &nbsp;·&nbsp; {section}</div>
            <h1>Météo en France</h1>
            <p>Historique quotidien et dernières mesures des stations.</p>
        </section>
        """,
        unsafe_allow_html=True,
    )


def show_history():
    show_hero("Archives")
    st.subheader("Les saisons en données")
    st.markdown(
        '<p class="section-note">Choisissez une période, un indicateur et les stations à comparer. '
        "L'historique est lu dans PostgreSQL.</p>",
        unsafe_allow_html=True,
    )

    try:
        stations = load_station_options()
        min_day, max_day = load_history_bounds()
    except Exception as error:
        st.error(f"Connexion ou lecture PostgreSQL impossible : {error}")
        return

    if not stations or min_day is None or max_day is None:
        st.info("Aucune donnée historique disponible. Le chargement batch doit d'abord alimenter PostgreSQL.")
        return

    station_names = {station_id: name for station_id, name in stations}
    chosen_stations = st.sidebar.multiselect(
        "Stations à comparer",
        options=list(station_names),
        default=list(station_names),
        format_func=lambda station_id: station_names[station_id],
    )
    default_start = max(min_day, max_day - timedelta(days=13))
    selected_period = st.sidebar.date_input(
        "Période",
        value=(default_start, max_day),
        min_value=min_day,
        max_value=max_day,
    )
    metric_label = st.sidebar.selectbox("Indicateur", list(DAILY_METRICS))

    if not chosen_stations:
        st.info("Sélectionnez au moins une station.")
        return
    if not isinstance(selected_period, (tuple, list)) or len(selected_period) != 2:
        st.info("Choisissez une date de début et une date de fin.")
        return

    start_day, end_day = selected_period
    if start_day > end_day:
        st.warning("La date de début doit précéder la date de fin.")
        return

    try:
        data = load_history(start_day, end_day, tuple(chosen_stations))
    except Exception as error:
        st.error(f"Lecture de l'historique impossible : {error}")
        return

    if data.empty:
        st.info("Aucune observation ne correspond à cette période et à ces stations.")
        return

    column, unit = DAILY_METRICS[metric_label]
    series = data[column].dropna()
    average = series.mean() if not series.empty else None
    high = series.max() if not series.empty else None

    cards = st.columns(3)
    cards[0].metric("Jours observés", f"{data['day'].nunique():,}".replace(",", " "))
    cards[1].metric(
        f"{metric_label} moyenne",
        f"{average:.1f} {unit}" if average is not None else "—",
    )
    cards[2].metric(
        "Maximum sur la période",
        f"{high:.1f} {unit}" if high is not None else "—",
    )

    chart = px.line(
        data,
        x="day",
        y=column,
        color="name",
        markers=True,
        color_discrete_map=STATION_COLORS,
        color_discrete_sequence=list(STATION_COLORS.values()),
        labels={"day": "Jour", column: f"{metric_label} ({unit})", "name": "Station"},
    )
    chart.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="#050505",
        font={"color": "#eeeeee"},
        margin={"l": 8, "r": 8, "t": 28, "b": 8},
        legend={"orientation": "h", "y": 1.13, "x": 0},
        hovermode="x unified",
    )
    chart.update_xaxes(showgrid=False)
    chart.update_yaxes(gridcolor="#303030", zeroline=False)
    st.plotly_chart(chart, width="stretch", config={"displayModeBar": False})

    map_col, sun_col = st.columns([1.15, 1])

    station_summary = (
        data.groupby(["name", "latitude", "longitude"], as_index=False)
        .agg(
            metric_avg=(column, "mean"),
            rain_total=("rain", "sum"),
            sunshine_h=("sunshine", lambda s: s.mean() / 3600.0),
            daylight_h=("daylight", lambda s: s.mean() / 3600.0),
            night_h=("night", lambda s: s.mean() / 3600.0),
        )
    )
    station_summary["label"] = station_summary.apply(
        lambda r: f"{r['name']} · {r['metric_avg']:.1f} {unit}", axis=1
    )
    map_scale = WIND_SCALE if column in ("rain", "snow", "wind_speed") else TEMPERATURE_SCALE
    hist_map = build_france_map(
        station_summary,
        color_col="metric_avg",
        color_label=f"{metric_label} ({unit})",
        color_scale=map_scale,
        hover_data={
            "latitude": False,
            "longitude": False,
            "label": False,
            "metric_avg": ":.1f",
            "rain_total": ":.1f",
        },
        text_col="label",
    )
    map_col.markdown("#### Carte de France (moyenne sur la période)")
    map_col.plotly_chart(hist_map, width="stretch", config={"displayModeBar": False})

    station_summary["Jour couvert"] = (
        station_summary["daylight_h"] - station_summary["sunshine_h"]
    ).clip(lower=0)
    sun_long = station_summary.rename(
        columns={"sunshine_h": "Ensoleillement", "night_h": "Nuit"}
    ).melt(
        id_vars="name",
        value_vars=["Ensoleillement", "Jour couvert", "Nuit"],
        var_name="Phase",
        value_name="Heures",
    )
    sun_chart = px.bar(
        sun_long,
        x="name",
        y="Heures",
        color="Phase",
        barmode="stack",
        color_discrete_map={
            "Ensoleillement": "#e6bf58",
            "Jour couvert": "#4f5d75",
            "Nuit": "#1f2d4d",
        },
        labels={"name": "", "Heures": "Heures / jour"},
    )
    sun_chart.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="#050505",
        height=400,
        margin={"l": 8, "r": 8, "t": 20, "b": 8},
        legend={"orientation": "h", "y": 1.12, "x": 0, "title": ""},
    )
    sun_chart.update_yaxes(gridcolor="#303030", range=[0, 24])
    sun_col.markdown("#### Ensoleillement et nuit (moyenne quotidienne)")
    sun_col.plotly_chart(sun_chart, width="stretch", config={"displayModeBar": False})

    with st.expander("Parcourir les observations"):
        st.dataframe(
            data.drop(columns=["latitude", "longitude"]).sort_values(
                ["day", "name"], ascending=[False, True]
            ),
            width="stretch",
            hide_index=True,
            column_config={
                "day": st.column_config.DateColumn("Jour"),
                "temp_min": st.column_config.NumberColumn("Min.", format="%.1f °C"),
                "temp_max": st.column_config.NumberColumn("Max.", format="%.1f °C"),
                "temp_mean": st.column_config.NumberColumn("Moyenne", format="%.1f °C"),
                "rain": st.column_config.NumberColumn("Pluie", format="%.1f mm"),
                "snow": st.column_config.NumberColumn("Neige", format="%.1f cm"),
                "wind_speed": st.column_config.NumberColumn("Vent", format="%.1f km/h"),
            },
        )


def show_realtime():
    show_hero("Flux en direct")
    heading, refresh = st.columns([5, 1])
    heading.subheader("Le bulletin du moment")
    if refresh.button("↻ Actualiser", width="stretch"):
        st.rerun()
    st.markdown(
        '<p class="section-note">Dernières mesures et classements lus directement dans Redis.</p>',
        unsafe_allow_html=True,
    )

    try:
        data, temperatures, winds = load_redis_snapshot()
    except Exception as error:
        st.error(f"Connexion ou lecture Redis impossible : {error}")
        return

    if data.empty:
        st.info("Redis ne contient pas encore de mesures. Démarrez le flux Kafka pour alimenter cette vue.")
        return

    wind_top = winds[0] if winds else None
    station_names_map = data.set_index("station_id")["name"].to_dict()
    cards = st.columns(4)
    cards[0].metric("Stations actives", len(data))
    cards[1].metric("Température moyenne", f"{data['temperature'].mean():.1f} °C")
    cards[2].metric(
        "Station la plus chaude",
        f"{data.loc[data['temperature'].idxmax(), 'name']} · {data['temperature'].max():.1f} °C",
    )
    cards[3].metric(
        "Vent le plus fort",
        f"{station_names_map.get(wind_top[0], wind_top[0])} · {wind_top[1]:.1f} km/h" if wind_top else "—",
    )

    map_df = data.copy()
    map_df["latitude"] = map_df["station_id"].map(lambda sid: STATION_COORDS.get(sid, (None, None))[0])
    map_df["longitude"] = map_df["station_id"].map(lambda sid: STATION_COORDS.get(sid, (None, None))[1])
    map_df = map_df.dropna(subset=["latitude", "longitude"])
    if not map_df.empty:
        map_df["label"] = map_df.apply(
            lambda r: f"{r['name']} · {r['temperature']:.1f} °C", axis=1
        )
        rt_map_col, rt_scatter_col = st.columns([1.25, 1])

        rt_map = build_france_map(
            map_df,
            color_col="temperature",
            color_label="Temp. (°C)",
            color_scale=TEMPERATURE_SCALE,
            hover_data={
                "latitude": False,
                "longitude": False,
                "label": False,
                "temperature": ":.1f",
                "humidity": ":.0f",
                "wind_speed": ":.1f",
            },
            text_col="label",
        )
        rt_map_col.markdown("#### Carte des stations en direct")
        rt_map_col.plotly_chart(rt_map, width="stretch", config={"displayModeBar": False})

        scatter_df = data.dropna(subset=["temperature", "humidity", "wind_speed"]).copy()
        scatter_df["bubble_size"] = scatter_df["wind_speed"].clip(lower=1.0)
        rt_scatter = px.scatter(
            scatter_df,
            x="humidity",
            y="temperature",
            size="bubble_size",
            color="name",
            text="name",
            color_discrete_map=STATION_COLORS,
            hover_data={"bubble_size": False, "wind_speed": ":.1f"},
            labels={
                "humidity": "Humidité (%)",
                "temperature": "Température (°C)",
                "wind_speed": "Vent (km/h)",
                "name": "Station",
            },
        )
        rt_scatter.update_traces(
            textposition="top center",
            textfont={"size": 11, "color": "#f2f2f2"},
        )
        rt_scatter.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="#050505",
            height=400,
            showlegend=False,
            margin={"l": 8, "r": 8, "t": 20, "b": 8},
        )
        rt_scatter.update_xaxes(gridcolor="#303030")
        rt_scatter.update_yaxes(gridcolor="#303030")
        rt_scatter_col.markdown("#### Température vs Humidité (taille = vent)")
        rt_scatter_col.plotly_chart(rt_scatter, width="stretch", config={"displayModeBar": False})

    left, right = st.columns(2)
    if temperatures:
        temp_frame = pd.DataFrame(temperatures, columns=["station_id", "score"])
        temp_frame["station"] = temp_frame["station_id"].map(
            data.set_index("station_id")["name"].to_dict()
        )
        figure = px.bar(
            temp_frame.sort_values("score"),
            x="score",
            y="station",
            orientation="h",
            color="score",
            color_continuous_scale=TEMPERATURE_SCALE,
            labels={"score": "Température (°C)", "station": ""},
        )
        figure.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="#050505",
            coloraxis_showscale=False,
            margin={"l": 8, "r": 8, "t": 20, "b": 8},
        )
        left.markdown("#### Classement des températures")
        left.plotly_chart(figure, width="stretch", config={"displayModeBar": False})

    if winds:
        wind_frame = pd.DataFrame(winds, columns=["station_id", "score"])
        wind_frame["station"] = wind_frame["station_id"].map(
            data.set_index("station_id")["name"].to_dict()
        )
        figure = px.bar(
            wind_frame.sort_values("score"),
            x="score",
            y="station",
            orientation="h",
            color="score",
            color_continuous_scale=WIND_SCALE,
            labels={"score": "Vitesse du vent (km/h)", "station": ""},
        )
        figure.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="#050505",
            coloraxis_showscale=False,
            margin={"l": 8, "r": 8, "t": 20, "b": 8},
        )
        right.markdown("#### Classement du vent")
        right.plotly_chart(figure, width="stretch", config={"displayModeBar": False})

    st.markdown("#### Stations suivies")
    st.dataframe(
        data.sort_values("name")[
            ["name", "measured_at", "temperature", "humidity", "wind_speed", "updated_at"]
        ],
        width="stretch",
        hide_index=True,
        column_config={
            "name": st.column_config.TextColumn("Station"),
            "measured_at": st.column_config.DatetimeColumn("Mesure (UTC)"),
            "temperature": st.column_config.NumberColumn("Température", format="%.1f °C"),
            "humidity": st.column_config.NumberColumn("Humidité", format="%d %%"),
            "wind_speed": st.column_config.NumberColumn("Vent", format="%.1f km/h"),
            "updated_at": st.column_config.DatetimeColumn("Reçue à (UTC)"),
        },
    )


st.sidebar.markdown("### Carnet météo")
st.sidebar.caption("FRANCE · BATCH + STREAMING")
view = st.sidebar.radio("Explorer", ["Historique", "Temps réel"], label_visibility="collapsed")
st.sidebar.divider()
st.sidebar.caption("Archives : PostgreSQL  ·  Flux : Redis")

if view == "Historique":
    show_history()
else:
    show_realtime()
