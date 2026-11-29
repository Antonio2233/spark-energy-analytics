"""What every series shown in the UI is, its unit, and the source it comes from.

The charts take their series names from here, so a name in a legend and its explanation never drift.
"""

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class Source:
    """Where a series comes from: a readable name, a public page and the endpoint the project calls."""

    name: str
    url: str | None
    endpoint: str


@dataclass(frozen=True)
class Entry:
    """One series: its column (or technology) key, display name, unit, meaning and source."""

    key: str
    label: str
    unit: str
    description: str
    source: Source


REE_FEED = Source(
    "REE · real-time demand and generation (Peninsula)",
    "https://demanda.ree.es/visiona/home",
    "demanda.ree.es/WSvisionaMovilesPeninsulaRest/resources/demandaGeneracionPeninsula, every 5 minutes",
)
REDATA = Source(
    "REE · REData API",
    "https://www.ree.es/en/datos/apidata",
    "apidatos.ree.es/es/datos: demanda/demanda-tiempo-real and mercados/precios-mercados-tiempo-real",
)
REE_FORECAST = Source(
    "REE · peninsular demand forecast",
    "https://demanda.ree.es/visiona/home",
    "demanda.ree.es/WSvisionaMovilesPeninsulaRest/resources/prevProgPeninsula, field pre",
)
OPEN_METEO_ARCHIVE = Source(
    "Open-Meteo · Historical Weather API",
    "https://open-meteo.com/en/docs/historical-weather-api",
    "archive-api.open-meteo.com/v1/archive, hourly, one request per city and month",
)
OPEN_METEO_CURRENT = Source(
    "Open-Meteo · Forecast API (current conditions)",
    "https://open-meteo.com/en/docs",
    "api.open-meteo.com/v1/forecast?current=…, captured every 5 minutes with the live feed",
)
MIBGAS = Source(
    "MIBGAS · yearly data files",
    "https://www.mibgas.es/en/file-access",
    "www.mibgas.es/es/file-access/MIBGAS_Data_YYYY.xlsx, product GDAES_D+1",
)
PROJECT = Source(
    "Computed in this project",
    None,
    "spain_electricity.features, national_holidays, models and desk",
)
SOURCES = (REE_FEED, REE_FORECAST, REDATA, OPEN_METEO_ARCHIVE, OPEN_METEO_CURRENT, MIBGAS, PROJECT)

WEIGHTED_CITIES = (
    "National value: the population-weighted mean of Madrid, Barcelona, Valencia, Seville and Bilbao."
)

# Saved model estimates; models.estimate_column names their columns.
ESTIMATES = (
    Entry(
        "expected_demand_mw",
        "Spark ML estimate",
        "MW",
        "Hourly demand estimated from contemporaneous five-city temperature and calendar.",
        PROJECT,
    ),
    Entry(
        "expected_spot_price_eur_mwh",
        "Spark ML estimate",
        "€/MWh",
        "Hourly day-ahead price estimated from the gas price, renewable share, demand, hour and "
        "Iberian-exception regime of the same hour.",
        PROJECT,
    ),
    Entry(
        "expected_renewable_share",
        "Spark ML estimate",
        "%",
        "Renewable share estimated from wind at 100 m, solar radiation, demand, hour and month of the same "
        "hour.",
        PROJECT,
    ),
)


def _through_2025(estimate: Entry) -> Entry:
    """Describe the same estimate from the model refit on 2021-2025, shown beside the update."""
    return Entry(
        f"{estimate.key}_through_2025",
        f"{estimate.label}, through 2025",
        estimate.unit,
        "Estimate of the model refit on 2021-2025, on the hours the update is evaluated on, so both "
        "training periods are compared on identical hours.",
        PROJECT,
    )


VARIABLES = (
    Entry(
        "demand_mw",
        "Demand (5-min feed)",
        "MW",
        "Electricity demand of the peninsular system, published every 5 minutes. It is the demand the "
        "streaming job sees; an hourly value is the mean of its twelve readings.",
        REE_FEED,
    ),
    Entry(
        "actual_demand_mw",
        "Actual demand (REData)",
        "MW",
        "National demand as REData publishes it ('Demanda nacional en tiempo real', series Real). It is the "
        "series REE's national forecast predicts. It runs about 5% above the peninsular feed; that the gap "
        "is the demand of the Balearic and Canary Islands, Ceuta and Melilla is an inference from its size.",
        REDATA,
    ),
    Entry(
        "forecast_demand_mw",
        "REE forecast",
        "MW",
        "REE's own forecast of national demand (series Prevista), at the same 5-minute grain. It is "
        "compared with the national actual demand; the demand model's baseline is REE's peninsular "
        "forecast instead.",
        REDATA,
    ),
    Entry(
        "renewable_share",
        "Renewable share",
        "%",
        "Share of demand covered by wind, solar and hydro in the same hour: (wind + solar PV + solar "
        "thermal + hydro) / demand. Computed in this project from the 5-minute feed.",
        REE_FEED,
    ),
    Entry(
        "spot_price_eur_mwh",
        "Day-ahead price",
        "€/MWh",
        "Wholesale price of the day-ahead electricity market in Spain (REData 'Precio mercado spot'). Until "
        "September 2025 the four quarters of an hour repeat the hourly price; from October 2025 they "
        "differ in most hours. An hourly value is the mean of its quarters.",
        REDATA,
    ),
    Entry(
        "pvpc_eur_mwh",
        "PVPC",
        "€/MWh",
        "Hourly energy price of the regulated tariff for households and small consumers (Precio Voluntario "
        "para el Pequeño Consumidor).",
        REDATA,
    ),
    Entry(
        "temperature_c",
        "Temperature",
        "°C",
        f"Air temperature at 2 m. {WEIGHTED_CITIES}",
        OPEN_METEO_ARCHIVE,
    ),
    Entry(
        "shortwave_radiation_wm2",
        "Solar radiation",
        "W/m²",
        f"Sunlight reaching the ground (shortwave radiation); it drives solar output. {WEIGHTED_CITIES}",
        OPEN_METEO_ARCHIVE,
    ),
    Entry(
        "wind_speed_100m_kmh",
        "Wind at 100 m",
        "km/h",
        f"Wind speed at 100 m above ground, around the height of a wind turbine's hub. {WEIGHTED_CITIES}",
        OPEN_METEO_ARCHIVE,
    ),
    Entry(
        "gas_price_eur_mwh",
        "Gas price",
        "€/MWh",
        "Spanish natural gas price for delivery the next day (MIBGAS product GDAES_D+1), assigned to its "
        "delivery day and repeated over its 24 hours. Gas sets the cost of combined-cycle plants.",
        MIBGAS,
    ),
    Entry(
        "day_type",
        "Weekend or holiday",
        "",
        "Saturdays, Sundays and the ten national holidays (nine fixed dates plus Good Friday). Demand on "
        "those days looks like a Sunday's.",
        PROJECT,
    ),
    Entry(
        "peninsular_forecast_mw",
        "REE peninsular forecast",
        "MW",
        "REE's pre series forecasts the same peninsular system as demand_mw.",
        REE_FORECAST,
    ),
    Entry(
        "demand_mw_24h_ago",
        "Same hour yesterday",
        "MW",
        "Demand exactly 24 elapsed UTC hours earlier: the naive forecast the demand model must beat. Null "
        "across gaps and on the day after the excluded blackout.",
        PROJECT,
    ),
    Entry(
        "spot_price_eur_mwh_24h_ago",
        "Same hour yesterday",
        "€/MWh",
        "Day-ahead price exactly 24 elapsed UTC hours earlier: the price model's persistence baseline. "
        "Null across gaps.",
        PROJECT,
    ),
    Entry(
        "renewable_share_24h_ago",
        "Same hour yesterday",
        "%",
        "Renewable share exactly 24 elapsed UTC hours earlier: the renewable-share model's persistence "
        "baseline. Null across gaps.",
        PROJECT,
    ),
    *ESTIMATES,
    *(_through_2025(estimate) for estimate in ESTIMATES),
    Entry(
        "renewable_mw",
        "Renewable output",
        "MW",
        "Wind, PV, solar thermal and hydro output inferred from the stream's renewable share times demand.",
        PROJECT,
    ),
    Entry(
        "residual_demand_mw",
        "Residual demand",
        "MW",
        "Demand minus wind, PV, solar thermal and hydro; it is not a measure of unmet demand.",
        PROJECT,
    ),
    Entry(
        "combined_cycle_share",
        "Combined cycle / load",
        "%",
        "Combined-cycle output divided by demand; this excludes other technologies that may also burn gas.",
        PROJECT,
    ),
    Entry(
        "fuel_cost_eur_mwh",
        "Fuel cost equivalent",
        "€/MWh electric",
        "Daily MIBGAS gas price divided by user-selected conversion efficiency on the same energy basis. "
        "Scenario only; CO₂ and nonfuel costs are excluded.",
        PROJECT,
    ),
    Entry(
        "fuel_spread_eur_mwh",
        "Fuel-only spread",
        "€/MWh electric",
        "Hourly spot delivery price minus the fuel cost scenario. "
        "It is not net profit or a clean spark spread.",
        PROJECT,
    ),
)

# Color slot order of the mix chart: adjacent slots are the validated color pairs.
TECHNOLOGIES = (
    Entry(
        "hydro",
        "Hydro",
        "MW",
        "Electricity from water held in reservoirs or flowing in rivers. It is net of pumped storage: when "
        "plants pump water uphill to store energy they consume, so the value can drop below zero.",
        REE_FEED,
    ),
    Entry(
        "solar_pv",
        "Solar PV",
        "MW",
        "Photovoltaic panels, which turn sunlight directly into electricity: zero at night, highest around "
        "midday.",
        REE_FEED,
    ),
    Entry(
        "wind",
        "Wind",
        "MW",
        "Wind turbines. Output follows the weather, by day and by night.",
        REE_FEED,
    ),
    Entry(
        "solar_thermal",
        "Solar thermal",
        "MW",
        "Concentrated solar power: mirrors heat a fluid that drives a steam turbine. Heat storage lets some "
        "plants keep running after sunset.",
        REE_FEED,
    ),
    Entry(
        "nuclear",
        "Nuclear",
        "MW",
        "Nuclear power plants. Output is almost flat and changes only when a reactor stops for refuelling or "
        "maintenance.",
        REE_FEED,
    ),
    Entry(
        "combined_cycle",
        "Combined cycle",
        "MW",
        "Natural gas plants with a gas turbine and a steam turbine. They are flexible and cover peaks and "
        "hours without wind or sun; their cost follows the gas price.",
        REE_FEED,
    ),
    Entry(
        "coal",
        "Coal",
        "MW",
        "Coal-fired power plants, almost phased out in Spain.",
        REE_FEED,
    ),
    Entry(
        "cogeneration_other",
        "Cogeneration and other",
        "MW",
        "Industrial plants that produce heat and electricity together, mostly with gas, plus waste and other "
        "minor sources.",
        REE_FEED,
    ),
)

DATASETS = {
    "peninsular_forecast": ("REE's peninsular demand forecast, every 5 minutes", REE_FORECAST),
    "generation": ("Demand and generation mix, every 5 minutes", REE_FEED),
    "demand_forecast": ("Actual, forecast and scheduled national demand, every 5 minutes", REDATA),
    "market_price": ("Day-ahead market price and PVPC", REDATA),
    "weather": ("Hourly weather in five cities", OPEN_METEO_ARCHIVE),
    "gas_price": ("Daily natural gas price (day-ahead product)", MIBGAS),
    "hourly_features": ("All of the above joined by hour: the input of the models", PROJECT),
}

# Dataset columns that are not series of their own: keys, calendar fields and stream bookkeeping.
ATTRIBUTES = {
    "generation_fraction": (
        "%",
        "Share of positive output across the eight tracked technologies, not share of demand.",
    ),
    "peak_demand_mw": ("MW", "Highest observed demand within the selected desk time window."),
    "peninsular_forecast_mw": (
        "MW",
        "REE's peninsular forecast (pre from prevProgPeninsula); the demand model baseline.",
    ),
    "peninsular_scheduled_mw": ("MW", "REE's peninsular scheduled demand (pro from prevProgPeninsula)."),
    "expected_demand_mw": (
        "MW",
        "Hourly demand estimated by Spark ML from contemporaneous temperature and calendar.",
    ),
    "demand_error_mw": ("MW", "Observed demand minus the model's expected demand; signed residual."),
    "alert_threshold_mw": (
        "MW",
        "99th percentile of absolute 2025 validation errors; never fitted on test errors.",
    ),
    "demand_alert": (
        "",
        "True when a complete hour exceeds the validation-calibrated absolute error threshold.",
    ),
    "prediction_status": ("", "missing_weather, provisional (fewer than 12 readings), or complete."),
    "split": (
        "",
        "Chronological evaluation split: validation (2025), test (2026), or update (the hours from the "
        "update's cutoff, 1 November 2026, scored by the model refit through October 2026).",
    ),
    "is_anomaly": ("", "True on the documented 28 April 2025 blackout date; excluded from model fitting."),
    "iberian_exception": (
        "",
        "Legal Iberian adjustment period: 15 June 2022 to 31 December 2023. "
        "Not an indicator of daily activation.",
    ),
    "ts_utc": ("", "Time of the reading, in UTC."),
    "hour_utc": ("", "Start of the hour, in UTC."),
    "local_date": ("", "Date in Spanish local time (Europe/Madrid)."),
    "local_hour": ("", "Hour of the day in Spanish local time, 0 to 23."),
    "day_of_week": ("", "Day of the week in local time: 1 is Monday, 7 is Sunday."),
    "is_weekend": ("", "True on Saturdays and Sundays, in local time."),
    "is_holiday": ("", "True on the ten national holidays."),
    "year": (
        "",
        "Partition column: year of the timestamp (UTC in the source datasets, local in hourly_features).",
    ),
    "month": (
        "",
        "Partition column: month of the timestamp (UTC in the source datasets, local in hourly_features).",
    ),
    "series": ("", "Which price the row holds: spot (day-ahead market) or pvpc."),
    "price_eur_mwh": ("€/MWh", "The price of that series at that time."),
    "city": ("", "City of the weather point: madrid, barcelona, valencia, seville or bilbao."),
    "delivery_date": ("", "Day the gas is delivered, which is the day its price applies to."),
    "scheduled_demand_mw": ("MW", "Demand scheduled in the market programmes (REData series Programada)."),
    "solar_mw": (
        "MW",
        "REE's total solar field (sol). It equals solar PV plus solar thermal until November 2025 and falls "
        "below their sum from December 2025 (by 2,235 MW on average in June 2026), for reasons not checked; "
        "the renewable share uses PV plus thermal instead.",
    ),
    "net_interchange_mw": (
        "MW",
        "Net balance of the exchanges with neighbouring systems. Its sign convention has not been checked.",
    ),
    "window_start": ("", "Start of the event-time window, in UTC."),
    "window_end": ("", "End of the event-time window, in UTC."),
    "avg_demand_mw": ("MW", "Mean demand of the readings in the window."),
    "max_demand_mw": ("MW", "Highest demand reading in the window."),
    "avg_renewable_share": ("%", "Mean renewable share of the readings in the window."),
    "n_readings": ("", "Unique readings in the window: 3 per complete quarter-hour, 12 per complete hour."),
    "batch_id": ("", "Micro-batch that wrote this version of the window; the UI keeps the latest one."),
}

_BY_KEY = {entry.key: entry for entry in VARIABLES + TECHNOLOGIES}
_TECHNOLOGY_COLUMNS = {f"{entry.key}_mw": entry for entry in TECHNOLOGIES}


def entry(key: str) -> Entry:
    """Return the entry of a column or technology key."""
    return _BY_KEY[key]


def label(key: str) -> str:
    """Return the display name of a column or technology key."""
    return _BY_KEY[key].label


def attribute(column: str) -> tuple[str, str]:
    """Return the unit and the meaning of a dataset column; blank strings when it is unknown."""
    item = _BY_KEY.get(column) or _TECHNOLOGY_COLUMNS.get(column)
    if item is not None:
        return item.unit, item.description
    return ATTRIBUTES.get(column, ("", ""))


def markdown(entries: Iterable[Entry]) -> str:
    """Return a Markdown list with each entry's name, unit, meaning and linked source."""
    lines = []
    for item in entries:
        unit = f" ({item.unit})" if item.unit else ""
        source = f"[{item.source.name}]({item.source.url})" if item.source.url else item.source.name
        lines.append(f"- **{item.label}**{unit}: {item.description} Source: {source}.")
    return "\n".join(lines)


ATTRIBUTES.update(
    {
        "model_version": ("", "Demand pipeline used for this monitored hour: main or update."),
        "model_train_until": ("", "Last training delivery date of the demand pipeline used for this hour."),
    }
)
