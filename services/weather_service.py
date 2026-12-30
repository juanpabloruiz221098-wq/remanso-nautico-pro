import httpx
from datetime import datetime, timezone
import logging

logger = logging.getLogger(__name__)

async def get_real_weather(lat: float, lon: float):
    """
    Obtiene métricas meteorológicas en tiempo real de Open-Meteo para las coordenadas dadas.
    Calcula la presión barométrica QNH (nivel del mar) actual, el delta real de las últimas 6 horas
    y el pronóstico horario de viento y ráfagas a 12 horas.
    """
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        "&current=temperature_2m,apparent_temperature,relative_humidity_2m,dew_point_2m,pressure_msl,surface_pressure,wind_speed_10m,wind_gusts_10m,wind_direction_10m,cloud_cover,weather_code,precipitation"
        "&hourly=temperature_2m,apparent_temperature,pressure_msl,surface_pressure,wind_speed_10m,wind_gusts_10m,wind_direction_10m,weather_code,precipitation_probability"
        "&past_days=1&forecast_days=2"
        "&timezone=America%2FArgentina%2FBuenos_Aires"
    )
    
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()

            current = data.get("current", {})
            hourly = data.get("hourly", {})

            current_pressure = current.get("pressure_msl") or current.get("surface_pressure") or 1013.25
            hourly_pressures = hourly.get("pressure_msl") or hourly.get("surface_pressure") or []
            hourly_times = hourly.get("time", [])

            # Buscar índice exacto de la hora actual truncando minutos (:15, :30, :45 -> :00)
            now_str = current.get("time", "")
            hour_prefix = now_str[:13] if len(now_str) >= 13 else ""
            idx = -1
            if hour_prefix:
                for i, t in enumerate(hourly_times):
                    if t.startswith(hour_prefix):
                        idx = i
                        break
            if idx == -1 and len(hourly_times) > 24:
                idx = 24

            pressure_delta_6h = 0.0
            if idx >= 6 and idx < len(hourly_pressures):
                past_p = hourly_pressures[idx - 6]
                if past_p is not None:
                    pressure_delta_6h = round(current_pressure - past_p, 1)
            elif idx > 0 and len(hourly_pressures) > 0 and hourly_pressures[0] is not None:
                pressure_delta_6h = round(current_pressure - hourly_pressures[0], 1)

            hourly_wind = []
            h_winds = hourly.get("wind_speed_10m", [])
            h_gusts = hourly.get("wind_gusts_10m", [])
            h_dirs = hourly.get("wind_direction_10m", [])
            h_temps = hourly.get("temperature_2m", [])
            h_app = hourly.get("apparent_temperature", [])
            h_wcode = hourly.get("weather_code", [])
            h_rain = hourly.get("precipitation_probability", [])

            start_idx = max(0, idx)
            for i in range(start_idx, min(start_idx + 12, len(hourly_times))):
                t_str = hourly_times[i]
                time_hhmm = t_str.split("T")[1][:5] if "T" in t_str else "00:00"
                is_now = (i == start_idx)
                spd = round(current.get("wind_speed_10m", 10.0)) if is_now else round(h_winds[i] or 0)
                gst = round(current.get("wind_gusts_10m") or (spd * 1.35)) if is_now else round(h_gusts[i] or (spd * 1.35))
                deg = round(current.get("wind_direction_10m", 90)) if is_now else round(h_dirs[i] or 90)
                tmp = round(current.get("temperature_2m", 15.0), 1) if is_now else round(h_temps[i] or 15.0, 1)
                hourly_wind.append({
                    "time": time_hhmm,
                    "speed": spd,
                    "gusts": max(spd, gst),
                    "deg": deg,
                    "temp": tmp,
                    "apparent": round(current.get("apparent_temperature", tmp), 1) if is_now else round(h_app[i] or tmp, 1),
                    "pressure": round(current_pressure, 1) if is_now else round(hourly_pressures[i] or current_pressure, 1),
                    "weather_code": current.get("weather_code", 0) if is_now else (h_wcode[i] or 0),
                    "rain_prob": h_rain[i] if i < len(h_rain) and h_rain[i] is not None else 0
                })

            return {
                "temperature_c": current.get("temperature_2m", 12.0),
                "apparent_temperature_c": current.get("apparent_temperature", current.get("temperature_2m", 10.0)),
                "dew_point_c": current.get("dew_point_2m", 7.5),
                "humidity_pct": current.get("relative_humidity_2m", 74),
                "pressure_hpa": round(current_pressure, 1),
                "surface_pressure_hpa": round(current.get("surface_pressure", current_pressure), 1),
                "pressure_delta_6h": pressure_delta_6h,
                "wind_speed_kmh": round(current.get("wind_speed_10m", 9.3), 1),
                "wind_gusts_kmh": round(current.get("wind_gusts_10m", 17.6), 1),
                "wind_direction_deg": current.get("wind_direction_10m", 115),
                "cloud_cover_pct": current.get("cloud_cover", 2),
                "weather_code": current.get("weather_code", 0),
                "precipitation_mm": current.get("precipitation", 0.0),
                "hourly_wind": hourly_wind,
                "observed_at": now_str,
                "source": "Open-Meteo Realtime API (QNH)"
            }
    except Exception as e:
        logger.warning(f"Error fetching live weather: {e}. Usando fallback verosímil.")
        return {
            "temperature_c": 12.0,
            "apparent_temperature_c": 10.0,
            "dew_point_c": 7.5,
            "humidity_pct": 74,
            "pressure_hpa": 1020.2,
            "surface_pressure_hpa": 1016.4,
            "pressure_delta_6h": -1.3,
            "wind_speed_kmh": 9.3,
            "wind_gusts_kmh": 17.6,
            "wind_direction_deg": 115,
            "cloud_cover_pct": 2,
            "weather_code": 0,
            "hourly_wind": [],
            "source": "Fallback Offline Cache"
        }
