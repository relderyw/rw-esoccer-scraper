from fastapi import Depends, FastAPI, Header, HTTPException
from motor.motor_asyncio import AsyncIOMotorClient
from dotenv import load_dotenv
import httpx
import socketio
import asyncio
import hmac
import re
import os
from datetime import datetime, timezone, timedelta
from typing import Dict

# Sem /docs nem /openapi.json: a lista de rotas não fica pública.
app = FastAPI(title="RW Tips - Esoccer Result Scraper v2.0",
              docs_url=None, redoc_url=None, openapi_url=None)

# Fuso horário do usuário (UTC-4)
USER_TZ = timezone(timedelta(hours=-4))


# ====================== CONFIG ======================
load_dotenv()
MONGO_URI = os.getenv("MONGO_URI")
if not MONGO_URI:
    raise RuntimeError("MONGO_URI não configurada; defina-a no ambiente ou no arquivo .env")

# Senha que o site envia no cabeçalho X-Api-Key. Sem ela configurada, a API recusa todos os pedidos de dados.
API_KEY = os.getenv("HISTORY_API_KEY", "").strip()


async def require_key(x_api_key: str = Header(default="")):
    if not API_KEY:
        raise HTTPException(status_code=503, detail="HISTORY_API_KEY não configurada")
    if not hmac.compare_digest(x_api_key.encode(), API_KEY.encode()):
        raise HTTPException(status_code=401, detail="Não autorizado")


client = AsyncIOMotorClient(MONGO_URI)
db = client["estrelabet_esoccer"]
matches = db["finished_matches"]
MAX_STORED_MATCHES = 2000


async def prune_oldest_matches() -> int:
    total = await matches.count_documents({})
    excess = total - MAX_STORED_MATCHES
    if excess <= 0:
        return 0

    oldest_matches = await matches.find({}, {"_id": 1}).sort(
        "finished_at", 1
    ).limit(excess).to_list(length=excess)
    old_ids = [match["_id"] for match in oldest_matches]
    if not old_ids:
        return 0

    result = await matches.delete_many({"_id": {"$in": old_ids}})
    print(
        f"🧹 [MONGO] Removidos {result.deleted_count} registros mais antigos; "
        f"limite: {MAX_STORED_MATCHES}."
    )
    return result.deleted_count

# ====================== AUXILIARES ======================


def extract_pure_nick_canonical(raw: str) -> str:
    if not raw or not isinstance(raw, str):
        return ""

    # Common team names and abbreviations
    common_teams = [
        'Spain', 'France', 'Germany', 'Italy', 'Brazil', 'Argentina', 'Portugal', 'Netherlands', 'England', 'Belgium',
        'Real Madrid', 'Barcelona', 'FC Bayern', 'Man City', 'Man Utd', 'Liverpool', 'PSG', 'Juventus', 'Arsenal', 'Chelsea',
        'Borussia Dortmund', 'Bayer Leverkusen', 'Napoli', 'AC Milan', 'Inter', 'Inter de Milão', 'Atletico Madrid', 'Sevilla',
        'Piemonte Calcio', 'Latium', 'Genoa', 'Roma', 'RB Leipzig', 'Real Sociedad', 'Athletic Club', 'Aston Villa', 'Spurs'
    ]
    known_acronyms = ['PSG', 'RMA', 'FCB', 'MCI', 'MUN', 'LIV', 'CHE', 'ARS',
                      'TOT', 'JUV', 'MIL', 'INT', 'NAP', 'BVB', 'ATM', 'FC', 'CF', 'SC']

    # 1. Parentheses logic
    paren_match = re.search(r'(.*?)\((.*?)\)', raw)
    if paren_match:
        part1, part2 = paren_match.group(
            1).strip(), paren_match.group(2).strip()

        is_p1_caps = bool(
            re.match(r'^[A-Z0-9\s_]+$', part1)) and len(part1) > 1
        is_p2_caps = bool(
            re.match(r'^[A-Z0-9\s_]+$', part2)) and len(part2) > 1

        if is_p2_caps and not is_p1_caps:
            return part2
        if is_p1_caps and not is_p2_caps:
            return part1

        if any(team in part1 for team in common_teams):
            return part2
        if any(team in part2 for team in common_teams):
            return part1

        return part2

    # 2. No parentheses logic
    clean_str = raw.strip()

    if " " not in clean_str and re.match(r'^[A-Z0-9_]+$', clean_str) and clean_str not in known_acronyms:
        return clean_str

    # Strip known teams out completely
    team_words_to_remove = sorted(
        common_teams + known_acronyms, key=len, reverse=True)
    for team in team_words_to_remove:
        clean_str = re.sub(rf'\b{re.escape(team)}\b',
                           '', clean_str, flags=re.IGNORECASE).strip()

    clean_str = re.sub(r'^[-·]+|[-·]+$', '', clean_str).strip()
    clean_str = re.sub(r'\s+', ' ', clean_str)

    if clean_str:
        return clean_str

    # Ultimate fallback
    parts = raw.split()
    if len(parts) > 1:
        return parts[-1]

    return raw.strip()


def map_league_name(name: str, duration: str = "8 min") -> str:
    original = name.upper()

    # Normalização de Valkyrie / Valhalla
    if "VALKYRIE" in original or "VALKIRYE" in original:
        return "VALKYRIE CUP"
    if "VALHALLA" in original:
        return "VALHALLA CUP"

    if "H2H" in original:
        return "H2H GG LEAGUE"

    if "BATTLE" in original:
        if "6" in duration or "3 MIN" in duration.upper() or "VOLTA" in original:
            return "VOLTA - 6 MIN"
        if "12" in duration:
            return "BATTLE - 12 MIN"
        return "BATTLE - 8 MIN"

    if "GT " in original or "GT LEAGUES" in original:
        return "GT LEAGUES"

    if "EAL" in original or "ADRIATIC" in original:
        return "ADRIATIC"

    if "CHAMPIONS LEAGUE" in original and "BATTLE" not in original:
        if "12" in duration or "6 MIN" in duration.upper():
            return "CHAMPIONS LEAGUE - 12 MIN"
        return "CHAMPIONS LEAGUE"

    if "CLA" in original or "CYBER LIVE ARENA" in original:
        return "CLA LEAGUE"

    # Garantir prefixo E-SOCCER se não tiver
    mapped = name.strip() or "UNKNOWN"
    if "ESOCCER" in mapped.upper() and "E-SOCCER" not in mapped.upper():
        # Substitui variações de Esoccer por E-SOCCER
        mapped = re.sub(r'Esoccer|esoccer|ESOCCER|E-SOCCER',
                        'E-SOCCER', mapped, flags=re.IGNORECASE)

    return mapped

# ====================== WHIZ (CYBERFIFA) ======================
WHIZ_MATCHES_API = "https://api-gateway.whiz-wereshark.com/matches/get-many"
WHIZ_SOCKET_URL = "https://api-gateway.whiz-wereshark.com"
WHIZ_PARTNER_ID = os.getenv("WHIZ_EXTERNAL_PARTNER_ID")
WHIZ_CATEGORY_SLUG = "cyberfifa"
WHIZ_FINISHED_STATUSES = (
    "encerrado", "encerrada", "finalizado", "finalizada",
    "terminou", "terminado", "terminada",
)
WHIZ_CANCELLED_STATUSES = ("cancelad", "adiad", "anulad")
WHIZ_FINALIZE_MAX_ATTEMPTS = 30
WHIZ_FINALIZE_LOG_INTERVAL = 6
WHIZ_TIME_FINALIZATION_SECONDS = {"3": 7 * 60, "4": 9 * 60}

# Jogos cyberfifa vistos no feed live: match_id -> metadados + contadores
whiz_live_matches: Dict[str, Dict] = {}


def whiz_parse_pair(value) -> tuple | None:
    if not isinstance(value, dict):
        return None
    try:
        return int(value.get("t1")), int(value.get("t2"))
    except (TypeError, ValueError):
        return None


def whiz_extract_nick(raw: str) -> str:
    # No feed da Whiz o formato e "Time (jogador)" (as vezes com sufixo "(E)")
    match = re.search(r'\(([^()]+)\)', raw or "")
    if match:
        return match.group(1).strip()
    return extract_pure_nick_canonical(raw)


def whiz_parse_snapshot(message) -> Dict | None:
    if not isinstance(message, dict) or message.get("messageType") != "match-info-snapshot":
        return None
    data = message.get("data")
    if not isinstance(data, dict):
        return None

    match_id = str(data.get("matchId") or "").strip()
    if not match_id:
        return None

    total = whiz_parse_pair(data.get("matchScore"))
    periods = data.get("periodsScore") if isinstance(
        data.get("periodsScore"), list) else []
    first_half = whiz_parse_pair(periods[0]) if periods else None
    match_time = data.get("matchTime")

    return {
        "match_id": match_id,
        "status": str(data.get("status") or "").strip(),
        "match_time": match_time if isinstance(match_time, (int, float)) else 0,
        "ft_home": total[0] if total else None,
        "ft_away": total[1] if total else None,
        "ht_home": first_half[0] if first_half else 0,
        "ht_away": first_half[1] if first_half else 0,
    }


def whiz_time_finalization_ready(entry: Dict, snapshot: Dict) -> bool:
    status = str(snapshot.get("status") or "").lower()
    if "2" not in status or "tempo" not in status:
        return False

    started_at = entry.get("started_at")
    if not isinstance(started_at, datetime):
        return False

    duration_match = re.search(
        r"2x([34])", str(entry.get("tournament_slug") or "").lower())
    if not duration_match:
        return False

    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    elapsed_seconds = (
        datetime.now(timezone.utc) - started_at.astimezone(timezone.utc)
    ).total_seconds()
    required_seconds = WHIZ_TIME_FINALIZATION_SECONDS[duration_match.group(1)]
    return elapsed_seconds >= required_seconds


async def whiz_snapshot_once(match_ids, timeout: float = 6.0) -> Dict[str, Dict]:
    """Assina os ids no push server e coleta um snapshot de placar de cada um."""
    if not WHIZ_PARTNER_ID:
        raise RuntimeError("WHIZ_EXTERNAL_PARTNER_ID não configurado")

    wanted = {str(mid) for mid in match_ids}
    if not wanted:
        return {}

    results: Dict[str, Dict] = {}
    done = asyncio.Event()
    sio = socketio.AsyncClient(reconnection=False)

    @sio.on("u")
    async def _on_update(*args):
        # O push server emite 'u' com mais de um argumento; o payload esta no dict
        message = next((a for a in args if isinstance(a, dict)), None)
        snapshot = whiz_parse_snapshot(message) if message else None
        if snapshot and snapshot["match_id"] in wanted:
            results[snapshot["match_id"]] = snapshot
            if len(results) == len(wanted):
                done.set()

    try:
        await sio.connect(
            f"{WHIZ_SOCKET_URL}?Language=pt-BR&externalPartnerId={WHIZ_PARTNER_ID}",
            socketio_path="/push-server-v2/",
            transports=["websocket"],
            wait_timeout=timeout,
        )
        await sio.emit("subscribe", {
            "messageType": "subscribe-match-info",
            "data": {"matchIds": [int(mid) for mid in wanted]},
        })
        try:
            await asyncio.wait_for(done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass
    except Exception as e:
        print(f"[WARN] Whiz socket falhou ({len(wanted)} ids): {e}")
    finally:
        try:
            await sio.disconnect()
        except Exception:
            pass

    return results


async def whiz_store_finished(match_id: str, entry: Dict, snapshot: Dict | None) -> bool:
    """Salva o placar após status final ou após o limite de tempo configurado."""
    if snapshot is None:
        return False

    status = snapshot["status"].lower()

    if any(k in status for k in WHIZ_CANCELLED_STATUSES):
        print(f"⏭️ [WHIZ] Ignorado (cancelado): {match_id} ({snapshot['status']})")
        return True

    finalization_method = "provider_status"
    if not any(k in status for k in WHIZ_FINISHED_STATUSES):
        if whiz_time_finalization_ready(entry, snapshot):
            finalization_method = "elapsed_time"
        else:
            attempt = entry["finalize_attempts"]
            if attempt == 1 or attempt % WHIZ_FINALIZE_LOG_INTERVAL == 0:
                print(
                    f"⏳ [WHIZ] Aguardando finalização: {match_id} "
                    f"({snapshot['status'] or 'vazio'}; tentativa "
                    f"{attempt}/{WHIZ_FINALIZE_MAX_ATTEMPTS})"
                )
            return False

    if snapshot["ft_home"] is None or snapshot["ft_away"] is None:
        attempt = entry["finalize_attempts"]
        if attempt == 1 or attempt % WHIZ_FINALIZE_LOG_INTERVAL == 0:
            print(
                f"⏳ [WHIZ] Aguardando placar completo: {match_id} "
                f"(tentativa {attempt}/{WHIZ_FINALIZE_MAX_ATTEMPTS})"
            )
        return False

    ft_home, ft_away = snapshot["ft_home"], snapshot["ft_away"]
    home_raw, away_raw = entry["home_raw"], entry["away_raw"]
    league_mapped = map_league_name(entry["tournament_slug"])

    doc = {
        "event_id": f"whiz-{match_id}",
        "league": league_mapped,
        "league_mapped": league_mapped,
        "category_slug": WHIZ_CATEGORY_SLUG,
        "tournament_slug": entry["tournament_slug"],
        "home_raw": home_raw,
        "away_raw": away_raw,
        "home_nick": whiz_extract_nick(home_raw),
        "away_nick": whiz_extract_nick(away_raw),
        "ht_home": snapshot["ht_home"],
        "ht_away": snapshot["ht_away"],
        "ft_home": ft_home,
        "ft_away": ft_away,
        "status": snapshot["status"],
        "home_score_ht": snapshot["ht_home"],
        "away_score_ht": snapshot["ht_away"],
        "home_score_ft": ft_home,
        "away_score_ft": ft_away,
        "started_at": entry["started_at"],
        "finished_at": datetime.now(USER_TZ),
        "source": "whiz_api",
        "finalization_method": finalization_method,
    }

    await matches.update_one({"event_id": doc["event_id"]}, {"$set": doc}, upsert=True)
    await prune_oldest_matches()
    finalization_label = (
        "tempo decorrido" if finalization_method == "elapsed_time"
        else "status do provedor"
    )
    print(
        f"✅ WHIZ: {doc['home_nick']} {ft_home}-{ft_away} {doc['away_nick']} "
        f"({doc['league_mapped']}; finalização por {finalization_label})"
    )
    return True


async def whiz_scraper_loop():
    print("🚀 Whiz CyberFIFA scraper iniciado (10s)")
    if not WHIZ_PARTNER_ID:
        print("⚠️ [WHIZ] Desativado: configure WHIZ_EXTERNAL_PARTNER_ID no ambiente.")
        return

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "x-external-partner-id": WHIZ_PARTNER_ID,
        "x-lang": "pt-BR",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    }

    async with httpx.AsyncClient(timeout=20) as client:
        while True:
            try:
                r = await client.post(
                    WHIZ_MATCHES_API,
                    json={"service": "live", "sportId": 18, "limit": 200},
                    headers=headers,
                )
                r.raise_for_status()
                items = ((r.json().get("result") or {}).get("items")) or []

                current_ids = set()
                for item in items:
                    if str((item.get("category") or {}).get("slug", "")).lower() != WHIZ_CATEGORY_SLUG:
                        continue
                    match_id = str(item.get("id") or "")
                    if not match_id.isdigit():
                        continue
                    current_ids.add(match_id)

                    entry = whiz_live_matches.get(match_id)
                    if entry is None:
                        started_at = None
                        start_at = item.get("startAt")
                        if isinstance(start_at, (int, float)):
                            started_at = datetime.fromtimestamp(
                                start_at, tz=timezone.utc).astimezone(USER_TZ)
                        whiz_live_matches[match_id] = {
                            "home_raw": (item.get("homeTeam") or {}).get("name") or "",
                            "away_raw": (item.get("awayTeam") or {}).get("name") or "",
                            "tournament_slug": (item.get("tournament") or {}).get("slug") or "",
                            "started_at": started_at,
                            "misses": 0,
                            "finalize_attempts": 0,
                        }
                        print(
                            f"🔎 [WHIZ] CyberFIFA detectado: {match_id} {whiz_live_matches[match_id]['home_raw']} x {whiz_live_matches[match_id]['away_raw']}")
                    else:
                        entry["misses"] = 0

                # A ausência por dois ciclos apenas libera a tentativa de finalização.
                to_finalize = []
                for match_id, entry in whiz_live_matches.items():
                    if match_id in current_ids:
                        continue
                    entry["misses"] += 1
                    if entry["misses"] >= 2:
                        to_finalize.append(match_id)

                if to_finalize:
                    snapshots = await whiz_snapshot_once(to_finalize)
                    for match_id in to_finalize:
                        entry = whiz_live_matches[match_id]
                        entry["finalize_attempts"] += 1
                        handled = await whiz_store_finished(
                            match_id, entry, snapshots.get(match_id))
                        if handled:
                            whiz_live_matches.pop(match_id, None)
                        elif entry["finalize_attempts"] >= WHIZ_FINALIZE_MAX_ATTEMPTS:
                            print(
                                f"⚠️ [WHIZ] Sem critério de finalização após "
                                f"{WHIZ_FINALIZE_MAX_ATTEMPTS} tentativas; "
                                f"não salvo: {match_id}"
                            )
                            whiz_live_matches.pop(match_id, None)
                        else:
                            entry["misses"] = 0

            except Exception as e:
                print(f"[WHIZ] erro no loop: {e}")

            await asyncio.sleep(10)

# ====================== ENDPOINTS ======================


@app.get("/health")
async def health():
    return {"status": "ok", "time": datetime.now(USER_TZ).isoformat()}



@app.get("/api/history", dependencies=[Depends(require_key)])
async def get_history(page: int = 1, limit: int = 30):
    five_days_ago = datetime.now(USER_TZ) - timedelta(days=5)

    skip = (page - 1) * limit
    cursor = matches.find({"finished_at": {"$gte": five_days_ago}}).sort(
        "finished_at", -1).skip(skip).limit(limit)
    results = await cursor.to_list(length=limit)
    for r in results:
        r.pop("_id", None)
        if hasattr(r.get("finished_at"), "isoformat"):
            # Ensure it is aware of timezone then convert to user local
            dt = r["finished_at"]
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            r["finished_at"] = dt.astimezone(USER_TZ).isoformat()
        if hasattr(r.get("started_at"), "isoformat"):
            dt = r["started_at"]
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            r["started_at"] = dt.astimezone(USER_TZ).isoformat()


    total = await matches.count_documents({"finished_at": {"$gte": five_days_ago}})
    return {"results": results, "page": page, "total": total}


@app.get("/api/finished/{event_id}", dependencies=[Depends(require_key)])
async def get_by_event_id(event_id: str):
    doc = await matches.find_one({"event_id": event_id})
    if doc:
        doc.pop("_id", None)
        if hasattr(doc.get("finished_at"), "isoformat"):
            dt = doc["finished_at"]
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            doc["finished_at"] = dt.astimezone(USER_TZ).isoformat()
        if hasattr(doc.get("started_at"), "isoformat"):
            dt = doc["started_at"]
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            doc["started_at"] = dt.astimezone(USER_TZ).isoformat()


        return doc
    return {"error": "not found"}


@app.on_event("startup")
async def startup():
    await prune_oldest_matches()
    asyncio.create_task(whiz_scraper_loop())

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
