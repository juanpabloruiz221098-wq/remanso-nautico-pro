import httpx
import re
import time
import logging
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Optional

logger = logging.getLogger(__name__)

ARG_TZ = timezone(timedelta(hours=-3))

# Catálogo focalizado en Gran Rosario, San Lorenzo, Río Carcarañá y Alrededores
PORTS_CONFIG = {
    "rosario": {
        "id": "rosario",
        "name": "Rosario (Costanera & Puente)",
        "river": "Río Paraná",
        "pref_name": "ROSARIO",
        "ina_series_id": 34,
        "ina_fallback_id": None,
        "lat": -32.9468,
        "lon": -60.6393,
        "species": ["Dorado", "Surubí", "Boga de Tosca", "Tararira"],
        "ecosystem": "parana_rosario",
        "default_level": 2.80,
        "default_alert": 5.00,
        "default_evac": 5.30
    },
    "san_lorenzo": {
        "id": "san_lorenzo",
        "name": "San Lorenzo (Campo de la Gloria)",
        "river": "Río Paraná / Arroyo San Lorenzo",
        "pref_name": "SAN LORENZO",
        "ina_series_id": 33,
        "ina_fallback_id": None,
        "lat": -32.7486,
        "lon": -60.7328,
        "species": ["Dorado", "Boga", "Manduví", "Variada de Cuero"],
        "ecosystem": "parana_rosario",
        "default_level": 2.95,
        "default_alert": 5.20,
        "default_evac": 5.70
    },
    "baigorria": {
        "id": "baigorria",
        "name": "Granadero Baigorria (Remanso Valerio)",
        "river": "Río Paraná (Pilotes del Puente)",
        "pref_name": "ROSARIO",
        "ina_series_id": 34,
        "ina_fallback_id": None,
        "lat": -32.8550,
        "lon": -60.7020,
        "species": ["Gran Dorado", "Surubí Pintado", "Boga Grande"],
        "ecosystem": "parana_rosario",
        "default_level": 2.80,
        "default_alert": 5.00,
        "default_evac": 5.30
    },
    "carcarana_andino": {
        "id": "carcarana_andino",
        "name": "Río Carcarañá (Pueblo Andino / Oliveros)",
        "river": "Río Carcarañá (Correderas de Tosca)",
        "pref_name": None,
        "ina_series_id": 6829,
        "ina_fallback_id": 26522,
        "lat": -32.6732,
        "lon": -60.8752,
        "species": ["Tararira de Tosca", "Doradillo", "Chafalote", "Bagre Sapo"],
        "ecosystem": "rio_carcarana",
        "default_level": 1.45,
        "default_alert": 3.20,
        "default_evac": 3.80
    },
    "carcarana_centro": {
        "id": "carcarana_centro",
        "name": "Carcarañá Centro (Parque Sarmiento & Saltos)",
        "river": "Río Carcarañá (Cascadas y Dique)",
        "pref_name": None,
        "ina_series_id": 44941,
        "ina_fallback_id": 38190,
        "lat": -32.8611,
        "lon": -61.2222,
        "species": ["Tararira", "Carpa Gigante", "Boga", "Moncholo"],
        "ecosystem": "rio_carcarana",
        "default_level": 1.60,
        "default_alert": 3.20,
        "default_evac": 3.80
    },
    "timbues": {
        "id": "timbues",
        "name": "Timbúes / La Ribera (Boca del Carcarañá)",
        "river": "Confluencia Carcarañá / Río Coronda",
        "pref_name": None,
        "ina_series_id": 33251,
        "ina_fallback_id": 33,
        "lat": -32.6167,
        "lon": -60.7333,
        "species": ["Surubí", "Dorado", "Moncholo", "Armado Chancho", "Patí"],
        "ecosystem": "confluencia_carcarana",
        "default_level": 2.90,
        "default_alert": 4.50,
        "default_evac": 5.00
    },
    "islas_victoria": {
        "id": "islas_victoria",
        "name": "Islas Frente a Rosario (Los Marinos / Charigüé)",
        "river": "Delta Entrerriano / Paraná",
        "pref_name": "VICTORIA",
        "ina_series_id": 32,
        "ina_fallback_id": None,
        "lat": -32.8900,
        "lon": -60.6100,
        "species": ["Tararira Lagunera", "Dorado al Golpe", "Surubí en Pozón"],
        "ecosystem": "islas_rosario",
        "default_level": 3.10,
        "default_alert": 4.60,
        "default_evac": 4.90
    },
    "villa_constitucion": {
        "id": "villa_constitucion",
        "name": "Villa Constitución / Arroyo Pavón",
        "river": "Río Paraná / Arroyo Pavón",
        "pref_name": "VILLA CONSTITUCION",
        "ina_series_id": 35,
        "ina_fallback_id": None,
        "lat": -33.2278,
        "lon": -60.3297,
        "species": ["Dorado", "Boga", "Patí Gigante", "Manduví"],
        "ecosystem": "parana_rosario",
        "default_level": 2.70,
        "default_alert": 4.50,
        "default_evac": 4.80
    }
}

_cached_prefectura_data: Dict[str, Any] = {}
_last_pna_fetch_time: Optional[float] = None
_last_pna_fail_time: Optional[float] = None
PNA_CACHE_TTL_SECONDS = 900       # 15 minutos
PNA_FAIL_COOLDOWN_SECONDS = 300   # 5 minutos si PNA bloquea la IP del servidor nube

_ina_obs_cache: Dict[int, Dict[str, Any]] = {}
INA_CACHE_TTL_SECONDS = 600       # 10 minutos


def _parse_iso_dt(ts: str) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


def _compute_state_label(level: float, var_24h: float, alert_m: float, evac_m: float, raw_state: str = "") -> str:
    base = "EN CRECIENTE" if var_24h > 0.02 else ("EN BAJANTE" if var_24h < -0.02 else "ESTACIONARIO")
    if raw_state:
        rs = raw_state.strip().upper()
        if "EVAC" in rs:
            return rs
        if "ALERTA" in rs:
            return rs
    if evac_m and level >= evac_m:
        return f"EVACUACIÓN ({base})"
    if alert_m and level >= alert_m:
        return f"ALERTA ({base})"
    return raw_state.strip().upper() if raw_state else base


async def fetch_prefectura_table() -> Dict[str, Any]:
    """Descarga y parsea la tabla oficial de Prefectura Naval Argentina (con cooldown si falla desde nube)."""
    global _cached_prefectura_data, _last_pna_fetch_time, _last_pna_fail_time

    now = time.time()
    if _cached_prefectura_data and _last_pna_fetch_time and (now - _last_pna_fetch_time < PNA_CACHE_TTL_SECONDS):
        return _cached_prefectura_data

    if _last_pna_fail_time and (now - _last_pna_fail_time < PNA_FAIL_COOLDOWN_SECONDS):
        return _cached_prefectura_data

    url = "https://contenidosweb.prefecturanaval.gob.ar/alturas/"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "es-AR,es;q=0.9"
    }

    parsed_ports = {}
    try:
        async with httpx.AsyncClient(timeout=4.5, verify=False, follow_redirects=True) as client:
            resp = await client.get(url, headers=headers)
            if resp.status_code == 200 and len(resp.text) > 5000:
                html = resp.text
                rows = re.findall(r'<tr[^>]*>(.*?)</tr>', html, re.DOTALL)
                for row in rows:
                    p_match = re.search(r'data-label=["\']Puerto:["\'][^>]*>(.*?)</th>', row, re.IGNORECASE | re.DOTALL)
                    if not p_match:
                        continue
                    p_name = re.sub(r'<[^>]+>', '', p_match.group(1)).strip().upper()

                    reg_match = re.search(r'data-label=["\']Ultimo Registro:["\'][^>]*>\s*([0-9\.\-]+)', row, re.IGNORECASE)
                    var_match = re.search(r'data-label=["\']Variacion["\'][^>]*>\s*([0-9\.\-]+)', row, re.IGNORECASE)
                    est_match = re.search(r'data-label=["\']Estado:["\'][^>]*>\s*([^<]+)', row, re.IGNORECASE)
                    date_match = re.search(r'data-label=["\']Fecha Hora:["\'][^>]*>\s*<b>(.*?)</b>', row, re.IGNORECASE | re.DOTALL)
                    alert_match = re.search(r'data-label=["\']Alerta:["\'][^>]*>\s*([0-9\.\-]+)', row, re.IGNORECASE)
                    evac_match = re.search(r'data-label=["\']Evacuaci[oó\?]n:["\'][^>]*>\s*([0-9\.\-]+)', row, re.IGNORECASE)
                    hist_match = re.search(r'page=historico&(?:amp;)?tiempo=7&(?:amp;)?id=(\d+)', row, re.IGNORECASE)

                    if not reg_match:
                        continue
                    try:
                        parsed_ports[p_name] = {
                            "level": float(reg_match.group(1)),
                            "variation": float(var_match.group(1)) if var_match else 0.0,
                            "state": est_match.group(1).strip().upper() if est_match else "ESTAC.",
                            "timestamp_str": date_match.group(1).strip() if date_match else "",
                            "alert": float(alert_match.group(1)) if alert_match else None,
                            "evac": float(evac_match.group(1)) if evac_match else None,
                            "history_id": hist_match.group(1).strip() if hist_match else None
                        }
                    except Exception as parse_err:
                        logger.debug(f"Error parseando puerto {p_name}: {parse_err}")

        if parsed_ports:
            _cached_prefectura_data = parsed_ports
            _last_pna_fetch_time = now
            _last_pna_fail_time = None
            logger.info(f"Prefectura Naval: {len(parsed_ports)} puertos actualizados con éxito.")
        else:
            _last_pna_fail_time = now
            logger.warning("Prefectura Naval no devolvió filas válidas; activando respaldo INA A5.")
    except Exception as e:
        _last_pna_fail_time = now
        logger.warning(f"Prefectura Naval inaccesible desde servidor ({e}); usando API oficial INA A5.")

    return _cached_prefectura_data


async def fetch_ina_series(series_id: int, days: int = 8) -> List[Dict[str, Any]]:
    """Consulta observaciones puntuales oficiales del Instituto Nacional del Agua (INA A5 / SINA)."""
    if not series_id:
        return []

    now_ts = time.time()
    cached = _ina_obs_cache.get(series_id)
    if cached and (now_ts - cached["ts"] < INA_CACHE_TTL_SECONDS) and cached["obs"]:
        return cached["obs"]

    now_utc = datetime.now(timezone.utc)
    t_start = (now_utc - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    t_end = (now_utc + timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%SZ")
    url = (
        f"https://alerta.ina.gob.ar/a5/obs/puntual/observaciones"
        f"?series_id={series_id}&timestart={t_start}&timeend={t_end}"
    )

    try:
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            resp = await client.get(url, headers={"Accept": "application/json", "User-Agent": "Remanso-Nautico/4.0"})
            if resp.status_code == 200:
                data = resp.json()
                obs = data if isinstance(data, list) else (data.get("observaciones") if isinstance(data, dict) else [])
                valid = [o for o in (obs or []) if o.get("valor") is not None and o.get("timestart")]
                valid.sort(key=lambda o: o["timestart"])
                if valid:
                    _ina_obs_cache[series_id] = {"ts": now_ts, "obs": valid}
                    return valid
    except Exception as e:
        logger.warning(f"Error consultando INA series_id={series_id}: {e}")

    return cached["obs"] if cached else []


async def get_ina_port_hydro(port_id: str, cfg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Construye el payload hidrométrico oficial en vivo desde INA A5 para cualquier puerto (Paraná o Carcarañá)."""
    series_candidates = [cfg.get("ina_series_id"), cfg.get("ina_fallback_id")]
    obs = []
    used_sid = None
    for sid in series_candidates:
        if not sid:
            continue
        obs = await fetch_ina_series(int(sid), days=8)
        if obs:
            used_sid = int(sid)
            break

    if not obs:
        return None

    latest = obs[-1]
    latest_val = round(float(latest["valor"]), 2)
    latest_dt = _parse_iso_dt(latest["timestart"])

    # Calcular variación real respecto a la lectura más cercana a 24 horas atrás
    obs_24 = obs[0]
    if latest_dt and len(obs) > 1:
        target_ts = latest_dt - timedelta(hours=24)
        best_diff = None
        for o in obs[:-1]:
            odt = _parse_iso_dt(o["timestart"])
            if not odt:
                continue
            diff = abs((odt - target_ts).total_seconds())
            if best_diff is None or diff < best_diff:
                best_diff = diff
                obs_24 = o

    var_24h = round(latest_val - float(obs_24["valor"]), 2)
    trend = "creciente" if var_24h > 0.02 else ("bajante" if var_24h < -0.02 else "estacionario")
    alert_m = cfg["default_alert"]
    evac_m = cfg["default_evac"]
    state_label = _compute_state_label(latest_val, var_24h, alert_m, evac_m)

    if latest_dt:
        local_dt = latest_dt.astimezone(ARG_TZ)
        reading_str = local_dt.strftime("%d/%m/%y %H:%M hs")
    else:
        reading_str = latest["timestart"][:16]

    is_carc = port_id.startswith("carcarana") or port_id == "timbues"
    src_label = (
        "INA • Red Hidrológica Nacional (SAT Cuenca Carcarañá)"
        if is_carc
        else "INA / Prefectura Naval Argentina (Oficial en Vivo)"
    )

    return {
        "port_id": port_id,
        "port_name": cfg["name"],
        "river_name": cfg["river"],
        "water_level_m": latest_val,
        "variation_24h_m": var_24h,
        "trend": trend,
        "state_label": state_label,
        "last_reading_time": f"{reading_str} (INA Serie #{used_sid})",
        "alert_level_m": alert_m,
        "evac_level_m": evac_m,
        "history_id": None,
        "ina_series_id": used_sid,
        "is_live": True,
        "data_source": src_label
    }


async def get_port_hydro(port_id: str) -> Dict[str, Any]:
    """Retorna telemetría hidrométrica oficial en vivo (Prefectura Naval + INA A5)."""
    cfg = PORTS_CONFIG.get(port_id)
    if not cfg:
        port_id = "rosario"
        cfg = PORTS_CONFIG["rosario"]

    pref_name = cfg.get("pref_name")

    # 1. Para puertos de la red Prefectura Naval (Paraná), intentar tabla directa de PNA
    if pref_name:
        table = await fetch_prefectura_table()
        if pref_name in table and table[pref_name].get("level") is not None:
            item = table[pref_name]
            level = round(float(item["level"]), 2)
            var = round(float(item.get("variation", 0.0)), 2)
            raw_state = item.get("state", "ESTAC.")
            alert_m = item.get("alert") or cfg["default_alert"]
            evac_m = item.get("evac") or cfg["default_evac"]

            trend = "estacionario"
            if "CRECE" in raw_state or var > 0.02:
                trend = "creciente"
            elif "BAJA" in raw_state or var < -0.02:
                trend = "bajante"

            return {
                "port_id": port_id,
                "port_name": cfg["name"],
                "river_name": cfg["river"],
                "water_level_m": level,
                "variation_24h_m": var,
                "trend": trend,
                "state_label": _compute_state_label(level, var, alert_m, evac_m, raw_state),
                "last_reading_time": f"{item.get('timestamp_str', 'Actual')} (PNA Oficial)",
                "alert_level_m": alert_m,
                "evac_level_m": evac_m,
                "history_id": item.get("history_id"),
                "ina_series_id": cfg.get("ina_series_id"),
                "is_live": True,
                "data_source": "Prefectura Naval Argentina (Oficial en Vivo)"
            }

    # 2. Consulta oficial INA A5 (funciona para Carcarañá, Timbúes Y todos los puertos del Paraná)
    ina_hydro = await get_ina_port_hydro(port_id, cfg)
    if ina_hydro:
        return ina_hydro

    # 3. Último recurso offline honesto (marcado explícitamente is_live=False para no pisar lecturas reales)
    return {
        "port_id": port_id,
        "port_name": cfg["name"],
        "river_name": cfg["river"],
        "water_level_m": cfg["default_level"],
        "variation_24h_m": 0.0,
        "trend": "estacionario",
        "state_label": "SIN SEÑAL OFICIAL",
        "last_reading_time": datetime.now(ARG_TZ).strftime("%d/%m/%y %H:%M hs (Sin conexión)"),
        "alert_level_m": cfg["default_alert"],
        "evac_level_m": cfg["default_evac"],
        "history_id": None,
        "ina_series_id": cfg.get("ina_series_id"),
        "is_live": False,
        "data_source": "Sin conexión temporal a PNA / INA (Valor de referencia)"
    }


async def get_port_history(port_id: str) -> List[Dict[str, Any]]:
    """Descarga los últimos 7 días de registros hidrométricos reales (PNA o INA A5)."""
    cfg = PORTS_CONFIG.get(port_id) or PORTS_CONFIG["rosario"]
    hydro = await get_port_hydro(port_id)
    history_id = hydro.get("history_id")

    # 1. Histórico directo Prefectura Naval si disponible
    if history_id:
        url = f"https://contenidosweb.prefecturanaval.gob.ar/alturas/?page=historico&tiempo=7&id={history_id}"
        try:
            async with httpx.AsyncClient(timeout=4.5, verify=False) as client:
                r = await client.get(url)
                if r.status_code == 200:
                    pattern = r'<td><i[^>]*></i>\s*([0-9\-]+)\s*<i[^>]*></i>\s*([0-9:]+)</td>\s*<td>([0-9\.]+)\s*Mts</td>'
                    matches = re.findall(pattern, r.text)
                    if matches:
                        results = []
                        step = max(1, len(matches) // 14)
                        for date_str, time_str, level_str in matches[::step]:
                            results.append({
                                "date": date_str,
                                "time": time_str,
                                "level": float(level_str),
                                "is_live": True
                            })
                        results.reverse()
                        return results
        except Exception as e:
            logger.warning(f"Error descargando histórico PNA para {port_id}: {e}")

    # 2. Histórico real de 7 días desde INA A5 (siempre disponible en la nube)
    for sid in [cfg.get("ina_series_id"), cfg.get("ina_fallback_id")]:
        if not sid:
            continue
        obs = await fetch_ina_series(int(sid), days=8)
        if obs:
            by_day: Dict[str, Dict[str, Any]] = {}
            for o in obs:
                dt = _parse_iso_dt(o["timestart"])
                if not dt:
                    continue
                local_dt = dt.astimezone(ARG_TZ)
                day_key = local_dt.strftime("%Y-%m-%d")
                by_day[day_key] = {
                    "date": day_key,
                    "time": local_dt.strftime("%H:%M"),
                    "level": round(float(o["valor"]), 2),
                    "is_live": True
                }
            if by_day:
                return [by_day[k] for k in sorted(by_day.keys())[-8:]]

    # 3. Fallback solo si PNA e INA están caídos
    base_level = hydro["water_level_m"]
    fallback_history = []
    now = datetime.now(ARG_TZ)
    for i in range(6, -1, -1):
        dt = now - timedelta(days=i)
        fallback_history.append({
            "date": dt.strftime("%Y-%m-%d"),
            "time": "12:00",
            "level": round(base_level, 2),
            "is_live": False
        })
    return fallback_history
