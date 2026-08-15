"""
Droper Price Bot - Automação de preços para a plataforma Droper
Executa varreduras periódicas, mostrando posição, visitas e concorrência.
Só altera preço se o AutoCut estiver ligado para aquele anúncio.

Para rodar:
  pip install flask curl_cffi
  python droper-bot.py

Acesse: http://localhost:5000
"""

from flask import Flask, jsonify, request, Response
from curl_cffi import requests as req_lib
from dotenv import load_dotenv
from functools import wraps
import threading
import time
import json
import os
import traceback

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))


app = Flask(__name__)

BOT_PASSWORD = os.environ.get("BOT_PASSWORD", "")


def check_auth(username, password):
    return password == BOT_PASSWORD


def requires_auth(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not BOT_PASSWORD:
            return f(*args, **kwargs)
        auth = request.authorization
        if not auth or not check_auth(auth.username, auth.password):
            return Response("Acesso negado", 401,
                            {"WWW-Authenticate": 'Basic realm="Droper Bot"'})
        return f(*args, **kwargs)
    return decorated


@app.before_request
def auth_all():
    if not BOT_PASSWORD:
        return
    auth = request.authorization
    if not auth or not check_auth(auth.username, auth.password):
        return Response("Acesso negado", 401,
                        {"WWW-Authenticate": 'Basic realm="Droper Bot"'})

API_BASE = "https://service.cataloko.com/api/"

# ── State ──────────────────────────────────────────────────────────────
bot_state = {
    "running": False,
    "scanning": False,
    "token": os.environ.get("DROPER_TOKEN", ""),
    "taxa": 0.13,
    "interval": 120,
    "min_prices": {},   # ad_id -> min receive value
    "autocut": {},      # ad_id -> True/False
    "last_results": [],
    "logs": [],
    "stats": {"total": 0, "cheapest": 0, "updated": 0, "blocked": 0},
}
bot_thread = None
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", BASE_DIR)
CONFIG_FILE = os.path.join(DATA_DIR, "droper_bot_config.json")
RESULTS_FILE = os.path.join(DATA_DIR, "droper_bot_results.json")


def save_config():
    try:
        with open(CONFIG_FILE, "w") as f:
            json.dump({
                "token": bot_state["token"],
                "taxa": bot_state["taxa"],
                "interval": bot_state["interval"],
                "min_prices": bot_state["min_prices"],
                "autocut": bot_state["autocut"],
            }, f)
    except Exception:
        pass


def save_results():
    """Save scan results locally so they persist across restarts."""
    try:
        serializable = []
        for r in bot_state["last_results"]:
            serializable.append({
                "ad": {
                    "id": r["ad"]["id"],
                    "nome": r["ad"]["nome"],
                    "foto": r["ad"].get("foto", ""),
                    "idDrop": r["ad"]["idDrop"],
                    "tamanhosFast": r["ad"].get("tamanhosFast", ""),
                    "precof": r["ad"]["precof"],
                    "preco": r["ad"].get("preco", ""),
                    "condicao": r["ad"].get("condicao", ""),
                    "tamanhos": r["ad"].get("tamanhos", []),
                    "status": r["ad"].get("status", {}),
                },
                "status": r["status"],
                "message": r.get("message", ""),
                "position": r.get("position", 0),
                "visitas": r.get("visitas", 0),
                "competitorPrice": r.get("competitorPrice", 0),
                "diff": r.get("diff", 0),
                "newPrice": r.get("newPrice"),
            })
        with open(RESULTS_FILE, "w") as f:
            json.dump({"results": serializable, "stats": bot_state["stats"]}, f)
    except Exception:
        pass


def load_results():
    """Load previously saved scan results."""
    try:
        if os.path.exists(RESULTS_FILE):
            with open(RESULTS_FILE) as f:
                data = json.load(f)
            bot_state["last_results"] = data.get("results", [])
            bot_state["stats"] = data.get("stats", bot_state["stats"])
            if bot_state["last_results"]:
                add_log(f"Carregados {len(bot_state['last_results'])} anúncios do cache", "success")
    except Exception:
        pass


def load_config():
    try:
        if os.path.exists(CONFIG_FILE):
            with open(CONFIG_FILE) as f:
                cfg = json.load(f)
            bot_state["token"] = cfg.get("token", bot_state["token"])
            bot_state["taxa"] = cfg.get("taxa", bot_state["taxa"])
            bot_state["interval"] = cfg.get("interval", bot_state["interval"])
            bot_state["min_prices"] = cfg.get("min_prices", {})
            bot_state["autocut"] = cfg.get("autocut", {})
    except Exception:
        pass


def add_log(msg, log_type=""):
    ts = time.strftime("%H:%M:%S")
    bot_state["logs"].insert(0, {"time": ts, "msg": msg, "type": log_type})
    bot_state["logs"] = bot_state["logs"][:200]
    print(f"[{ts}] {msg}")


# ── API Helpers ────────────────────────────────────────────────────────
def api_call(method, endpoint, body=None, extra_headers=None):
    headers = {
        "Authorization": bot_state["token"],
        "Content-Type": "application/json",
    }
    if extra_headers:
        headers.update(extra_headers)
    url = API_BASE + endpoint
    resp = req_lib.request(method, url, headers=headers, json=body, timeout=30, impersonate="chrome")
    resp.raise_for_status()
    return resp.json()


def api_get(endpoint):
    headers = {"Authorization": bot_state["token"]}
    url = API_BASE + endpoint
    resp = req_lib.get(url, headers=headers, timeout=30, impersonate="chrome")
    resp.raise_for_status()
    return resp.json()


def fetch_my_ads():
    add_log("Buscando anúncios...")
    all_ads = []
    seen_ids = set()
    api_total = None
    # API returns fewer results with larger page sizes, so we fetch
    # with multiple small sizes and merge to get all ads
    for page_size in [10, 7, 5, 4, 3, 2, 1]:
        page = 1
        empty_streak = 0
        while True:
            data = api_call("PUT", "adm/anuncios/v2", {
                "page": page, "amount": page_size, "status": ["aprovado"]
            })
            # capture expected total from API response
            if api_total is None and "total" in data:
                api_total = data["total"]
            batch = data.get("anuncios", [])
            if not batch:
                empty_streak += 1
                if empty_streak >= 2:
                    break
                page += 1
                continue
            empty_streak = 0
            for ad in batch:
                if ad["id"] not in seen_ids:
                    seen_ids.add(ad["id"])
                    all_ads.append(ad)
            # if we already found all ads the API says exist, stop early
            if api_total and len(all_ads) >= api_total:
                break
            page += 1
            if page > 50:
                break
        if api_total and len(all_ads) >= api_total:
            break
    if api_total and len(all_ads) < api_total:
        add_log(f"API reporta {api_total} anúncios mas só encontrei {len(all_ads)} — tentando page_size 6,8,9...", "warning")
        for page_size in [6, 8, 9, 11, 12, 13, 14, 15, 20]:
            if len(all_ads) >= api_total:
                break
            page = 1
            while True:
                try:
                    data = api_call("PUT", "adm/anuncios/v2", {
                        "page": page, "amount": page_size, "status": ["aprovado"]
                    })
                except Exception:
                    break
                batch = data.get("anuncios", [])
                if not batch:
                    break
                for ad in batch:
                    if ad["id"] not in seen_ids:
                        seen_ids.add(ad["id"])
                        all_ads.append(ad)
                if len(all_ads) >= api_total:
                    break
                page += 1
                if page > 50:
                    break
    add_log(f"Encontrados {len(all_ads)} anúncios aprovados" +
            (f" (API total: {api_total})" if api_total else ""), "success")
    data["anuncios"] = all_ads
    data["total"] = len(all_ads)
    return data


def fetch_drop_offers(drop_id):
    return api_get(f"drops/v5/{drop_id}/anuncios")


def fetch_size_offers(drop_id, id_tamanho):
    return api_get(f"drops/v6/{drop_id}/anuncios/{id_tamanho}")


# ── CapSolver Turnstile ────────────────────────────────────────────────
CAPSOLVER_KEY = os.environ.get("CAPSOLVER_KEY", "")
TURNSTILE_SITEKEY = os.environ.get("TURNSTILE_SITEKEY", "0x4AAAAAADiGA4kDEiNKZ4pE")
TURNSTILE_URL = "https://droper.app"
DISCORD_WEBHOOK = os.environ.get("DISCORD_WEBHOOK", "")


def notify_discord(ad_name, size, old_price, new_price, competitor_price):
    """Send Discord webhook notification on successful price cut."""
    try:
        taxa = bot_state["taxa"]
        recv = new_price * (1 - taxa)
        embed = {
            "title": "✂️ Price Cut",
            "color": 0x00b894,
            "fields": [
                {"name": "Produto", "value": ad_name, "inline": False},
                {"name": "Tamanho", "value": str(size), "inline": True},
                {"name": "Preço anterior", "value": f"R$ {old_price:.2f}", "inline": True},
                {"name": "Novo preço", "value": f"R$ {new_price:.2f}", "inline": True},
                {"name": "Concorrência", "value": f"R$ {competitor_price:.2f}", "inline": True},
                {"name": "Diferença", "value": f"-R$ {(competitor_price - new_price):.2f}", "inline": True},
                {"name": "Você recebe", "value": f"R$ {recv:.2f}", "inline": True},
            ],
            "footer": {"text": "Droper Price Bot"},
        }
        req_lib.post(DISCORD_WEBHOOK, json={"embeds": [embed]},
                     timeout=10, impersonate="chrome")
    except Exception as e:
        add_log(f"Discord webhook erro: {e}", "error")


def solve_turnstile():
    """Get a Turnstile token via CapSolver API."""
    # Create task
    resp = req_lib.post("https://api.capsolver.com/createTask", json={
        "clientKey": CAPSOLVER_KEY,
        "task": {
            "type": "AntiTurnstileTaskProxyLess",
            "websiteURL": TURNSTILE_URL,
            "websiteKey": TURNSTILE_SITEKEY,
        }
    }, timeout=30, impersonate="chrome")
    data = resp.json()
    if data.get("errorId", 0) != 0:
        raise Exception(f"CapSolver erro: {data.get('errorDescription', 'unknown')}")

    task_id = data["taskId"]

    # Poll for result
    for _ in range(60):
        time.sleep(2)
        resp = req_lib.post("https://api.capsolver.com/getTaskResult", json={
            "clientKey": CAPSOLVER_KEY,
            "taskId": task_id,
        }, timeout=30, impersonate="chrome")
        result = resp.json()
        status = result.get("status", "")
        if status == "ready":
            token = result["solution"]["token"]
            add_log(f"CapSolver: token obtido ({len(token)} chars)", "success")
            return token
        elif status == "failed":
            raise Exception(f"CapSolver falhou: {result.get('errorDescription', '')}")
        # else: processing, keep waiting

    raise Exception("CapSolver timeout (120s)")


def update_price(product_id, new_price):
    token = solve_turnstile()
    price_str = f"{new_price:.2f}"
    return api_call("PATCH", f"adm/produto/{product_id}/preco",
                    {"preco": price_str},
                    extra_headers={"turnstile": token})


# ── Main Scan ──────────────────────────────────────────────────────────
def run_scan(autocut_only=False):
    bot_state["scanning"] = True
    total_updated = 0
    total_cheapest = 0
    total_blocked = 0
    results = []

    try:
        ads_response = fetch_my_ads()
        ads = ads_response.get("anuncios", [])

        if autocut_only:
            ads = [ad for ad in ads if bot_state["autocut"].get(str(ad["id"]), False)]
            add_log(f"AutoCut: verificando {len(ads)} anúncios com cut ligado")

        # Group by drop
        ads_by_drop = {}
        for ad in ads:
            drop_id = ad["idDrop"]
            ads_by_drop.setdefault(drop_id, []).append(ad)

        for drop_id, drop_ads in ads_by_drop.items():
            # Fetch drop overview (v5)
            drop_data = None
            try:
                drop_data = fetch_drop_offers(drop_id)
            except Exception as e:
                add_log(f"Erro drop {drop_id}: {e}", "error")
                for ad in drop_ads:
                    results.append({
                        "ad": ad, "status": "error", "message": str(e)[:100],
                        "position": 0, "visitas": 0, "competitorPrice": 0, "diff": 0,
                    })
                continue

            for ad in drop_ads:
                try:
                    tamanhos = ad.get("tamanhos", [])
                    if not tamanhos:
                        results.append({
                            "ad": ad, "status": "skip", "message": "Sem tamanho",
                            "position": 0, "visitas": 0, "competitorPrice": 0, "diff": 0,
                        })
                        continue

                    tamanho = tamanhos[0]
                    size_title = tamanho.get("titulo", "")

                    # Find size in drop data
                    size_data = None
                    for s in drop_data.get("sizes", []):
                        if s.get("titulo") == size_title:
                            size_data = s
                            break

                    if not size_data or not size_data.get("temProdutos"):
                        results.append({
                            "ad": ad, "status": "first",
                            "position": 1, "visitas": 0,
                            "competitorPrice": 0, "diff": 0,
                            "message": "Único neste tamanho"
                        })
                        total_cheapest += 1
                        continue

                    # Get detailed offers (v6) — sorted by price
                    try:
                        offers = fetch_size_offers(drop_id, size_data["idTamanho"])
                    except Exception as e:
                        add_log(f"Erro ofertas {ad['nome']} tam {size_title}: {e}", "error")
                        results.append({
                            "ad": ad, "status": "error",
                            "position": 0, "visitas": 0, "competitorPrice": 0, "diff": 0,
                            "message": f"Erro: {str(e)[:80]}"
                        })
                        continue

                    # Determine condition
                    condicao = ad.get("condicao", "")
                    is_new = any(k in condicao for k in ["Novo", "DSWT", "DS"])
                    offer_key = "novos" if is_new else "usados"
                    offer_list = offers.get(offer_key, {}).get("produtos", []) or []

                    # Find MY product in the list to get position and visits
                    my_position = 0
                    my_visitas = 0
                    for idx, o in enumerate(offer_list):
                        if o["id"] == ad["id"]:
                            my_position = idx + 1
                            my_visitas = o.get("visitas", 0)
                            break

                    # Other sellers
                    other_offers = [o for o in offer_list if o["id"] != ad["id"]]

                    if not other_offers:
                        results.append({
                            "ad": ad, "status": "first",
                            "position": my_position or 1,
                            "visitas": my_visitas,
                            "competitorPrice": 0, "diff": 0,
                            "message": "Sem concorrência"
                        })
                        total_cheapest += 1
                        continue

                    lowest_other = min(o["precof"] for o in other_offers)
                    my_price = ad["precof"]
                    diff = my_price - lowest_other  # negative = I'm cheaper

                    # Already cheapest?
                    if my_price <= lowest_other:
                        results.append({
                            "ad": ad, "status": "first",
                            "position": my_position,
                            "visitas": my_visitas,
                            "competitorPrice": lowest_other,
                            "diff": diff,
                            "message": "Mais barato"
                        })
                        total_cheapest += 1
                        continue

                    # Check if autocut is ON for this ad
                    ad_id_str = str(ad["id"])
                    autocut_on = bot_state["autocut"].get(ad_id_str, False)

                    if not autocut_on:
                        # Just report, don't change price
                        results.append({
                            "ad": ad, "status": "waiting",
                            "position": my_position,
                            "visitas": my_visitas,
                            "competitorPrice": lowest_other,
                            "diff": diff,
                            "message": "AutoCut desligado"
                        })
                        continue

                    # New price = R$1 less than lowest
                    new_price = lowest_other - 0.01

                    # Check minimum price
                    taxa = bot_state["taxa"]
                    min_receive = bot_state["min_prices"].get(ad_id_str, 0)
                    if isinstance(min_receive, str):
                        min_receive = float(min_receive) if min_receive else 0
                    if min_receive > 0:
                        min_ad_price = min_receive / (1 - taxa)
                        if new_price < min_ad_price:
                            results.append({
                                "ad": ad, "status": "blocked",
                                "position": my_position,
                                "visitas": my_visitas,
                                "competitorPrice": lowest_other,
                                "diff": diff,
                                "message": f"Mín receber R$ {min_receive:.2f}"
                            })
                            total_blocked += 1
                            continue

                    # Update price via CapSolver + Turnstile
                    add_log(f"Atualizando {ad['nome']} tam {size_title}: R$ {my_price:.2f} → R$ {new_price:.2f}")
                    try:
                        update_price(ad["id"], new_price)
                        old_price = ad["precof"]
                        ad["precof"] = new_price
                        results.append({
                            "ad": ad, "status": "updated",
                            "position": 1,
                            "visitas": my_visitas,
                            "competitorPrice": lowest_other,
                            "diff": new_price - lowest_other,
                            "newPrice": new_price,
                            "message": f"R$ {old_price:.2f} → R$ {new_price:.2f}"
                        })
                        total_updated += 1
                        add_log(f"✓ {ad['nome']} tam {size_title} → R$ {new_price:.2f}", "success")
                        notify_discord(ad["nome"], size_title, old_price, new_price, lowest_other)
                    except Exception as e:
                        add_log(f"✗ Erro ao atualizar {ad['nome']}: {e}", "error")
                        results.append({
                            "ad": ad, "status": "error",
                            "position": my_position,
                            "visitas": my_visitas,
                            "competitorPrice": lowest_other,
                            "diff": diff,
                            "message": f"Erro: {str(e)[:80]}"
                        })

                    time.sleep(0.5)

                except Exception as e:
                    add_log(f"Erro anúncio {ad.get('id','?')}: {e}", "error")
                    traceback.print_exc()
                    results.append({
                        "ad": ad, "status": "error",
                        "position": 0, "visitas": 0,
                        "competitorPrice": 0, "diff": 0,
                        "message": str(e)[:100]
                    })

            time.sleep(0.3)

    except Exception as e:
        add_log(f"Erro na varredura: {e}", "error")
        traceback.print_exc()

    # Merge with previous results: keep new, update existing, remove gone
    old_by_id = {r["ad"]["id"]: r for r in bot_state["last_results"]} if bot_state["last_results"] else {}
    new_ids = {r["ad"]["id"] for r in results}
    old_ids = set(old_by_id.keys())

    if autocut_only:
        # Keep old results for ads that weren't scanned this time
        merged = list(results)
        for old_id, old_r in old_by_id.items():
            if old_id not in new_ids:
                merged.append(old_r)
        bot_state["last_results"] = merged
        bot_state["stats"] = {
            "total": len(merged),
            "cheapest": total_cheapest + sum(1 for r in old_by_id.values() if r.get("status") == "first" and r["ad"]["id"] not in new_ids),
            "updated": total_updated,
            "blocked": total_blocked,
        }
    else:
        added = new_ids - old_ids
        removed = old_ids - new_ids
        if added:
            add_log(f"Novos anúncios: {len(added)}", "success")
        if removed:
            add_log(f"Anúncios removidos: {len(removed)}")
        bot_state["last_results"] = results
        bot_state["stats"] = {
            "total": len(results),
            "cheapest": total_cheapest,
            "updated": total_updated,
            "blocked": total_blocked,
        }
    bot_state["scanning"] = False
    save_results()

    add_log(
        f"Varredura: {len(results)} anúncios | {total_updated} atualizados | "
        f"{total_cheapest} mais baratos | {total_blocked} bloqueados",
        "success" if total_updated > 0 else ""
    )


def bot_loop():
    while bot_state["running"]:
        run_scan(autocut_only=True)
        interval = bot_state["interval"]
        add_log(f"Próxima varredura em {interval // 60} min")
        for _ in range(interval):
            if not bot_state["running"]:
                break
            time.sleep(1)


# ── Flask Routes ───────────────────────────────────────────────────────
@app.route("/")
def index():
    return HTML_PAGE


@app.route("/api/state")
def get_state():
    serialized = []
    for r in bot_state["last_results"]:
        # Handle both live results (ad is full dict) and cached (ad is simplified)
        ad = r.get("ad", r)
        serialized.append({
            "adId": ad.get("id", 0),
            "nome": ad.get("nome", ""),
            "foto": ad.get("foto", ""),
            "tamanho": ad.get("tamanhosFast", ""),
            "preco": ad.get("precof", 0),
            "condicao": ad.get("condicao", ""),
            "position": r.get("position", 0),
            "visitas": r.get("visitas", 0),
            "competitorPrice": r.get("competitorPrice", 0),
            "diff": r.get("diff", 0),
            "status": r.get("status", ""),
            "newPrice": r.get("newPrice"),
            "message": r.get("message", ""),
        })
    return jsonify({
        "running": bot_state["running"],
        "scanning": bot_state["scanning"],
        "taxa": bot_state["taxa"],
        "interval": bot_state["interval"],
        "min_prices": bot_state["min_prices"],
        "autocut": bot_state["autocut"],
        "stats": bot_state["stats"],
        "logs": bot_state["logs"][:50],
        "results": serialized,
    })


@app.route("/api/start", methods=["POST"])
def start_bot():
    global bot_thread
    if bot_state["running"]:
        return jsonify({"ok": False, "msg": "Já rodando"})
    bot_state["running"] = True
    bot_thread = threading.Thread(target=bot_loop, daemon=True)
    bot_thread.start()
    add_log("Bot iniciado!", "success")
    return jsonify({"ok": True})


@app.route("/api/stop", methods=["POST"])
def stop_bot():
    bot_state["running"] = False
    add_log("Bot parado")
    return jsonify({"ok": True})


@app.route("/api/scan", methods=["POST"])
def manual_scan():
    if bot_state["scanning"]:
        return jsonify({"ok": False, "msg": "Já varrendo"})
    threading.Thread(target=run_scan, daemon=True).start()
    return jsonify({"ok": True})


@app.route("/api/config", methods=["POST"])
def update_config():
    data = request.json
    if "taxa" in data:
        bot_state["taxa"] = float(data["taxa"]) / 100
    if "interval" in data:
        bot_state["interval"] = int(data["interval"]) * 60
    if "token" in data:
        bot_state["token"] = data["token"]
    save_config()
    return jsonify({"ok": True})


@app.route("/api/set_min_price", methods=["POST"])
def set_min_price():
    data = request.json
    ad_id = str(data["adId"])
    value = float(data.get("value", 0))
    if value > 0:
        bot_state["min_prices"][ad_id] = value
    else:
        bot_state["min_prices"].pop(ad_id, None)
    save_config()
    return jsonify({"ok": True})


@app.route("/api/set_autocut", methods=["POST"])
def set_autocut():
    data = request.json
    ad_id = str(data["adId"])
    enabled = bool(data.get("enabled", False))
    bot_state["autocut"][ad_id] = enabled
    save_config()
    return jsonify({"ok": True})


@app.route("/api/set_all_autocut", methods=["POST"])
def set_all_autocut():
    data = request.json
    enabled = bool(data.get("enabled", False))
    for r in bot_state["last_results"]:
        ad_id = str(r["ad"]["id"])
        bot_state["autocut"][ad_id] = enabled
    save_config()
    return jsonify({"ok": True})


# ── HTML ───────────────────────────────────────────────────────────────
HTML_PAGE = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Droper Price Bot</title>
<style>
:root {
  --bg0: #0a0a0e;
  --bg1: #101016;
  --bg2: #16161e;
  --bg3: #1e1e2a;
  --bg4: #262636;
  --border: #252530;
  --text: #e4e4ea;
  --text2: #8585a0;
  --text3: #505068;
  --accent: #6c5ce7;
  --accent2: #a29bfe;
  --green: #00b894;
  --green2: #55efc4;
  --red: #d63031;
  --red2: #ff7675;
  --yellow: #fdcb6e;
  --orange: #e17055;
  --cyan: #00cec9;
}
* { margin:0; padding:0; box-sizing:border-box; }
body { font-family:'Inter','Segoe UI',system-ui,sans-serif; background:var(--bg0); color:var(--text); min-height:100vh; }

.header {
  background:var(--bg1); padding:16px 24px;
  display:flex; align-items:center; justify-content:space-between;
  border-bottom:1px solid var(--border);
}
.header h1 { font-size:18px; font-weight:700; letter-spacing:-0.5px; }
.header h1 span { color:var(--accent2); }
.header .ver { font-size:10px; color:var(--text3); margin-left:10px; }
.controls { display:flex; gap:8px; }
.btn {
  padding:7px 18px; border:none; border-radius:7px;
  font-size:12px; font-weight:600; cursor:pointer;
  transition:all .15s; letter-spacing:.2px;
}
.btn-start { background:var(--green); color:#000; }
.btn-start:hover { background:var(--green2); }
.btn-stop { background:var(--red); color:#fff; }
.btn-scan { background:var(--bg3); color:var(--text2); border:1px solid var(--border); }
.btn-scan:hover { background:var(--bg4); color:var(--text); }
.btn:disabled { opacity:.35; cursor:not-allowed; }

.config-bar {
  background:var(--bg1); padding:12px 24px;
  border-bottom:1px solid var(--border);
  display:flex; gap:18px; align-items:flex-end; flex-wrap:wrap;
}
.cfg label {
  font-size:9px; color:var(--text3); text-transform:uppercase;
  letter-spacing:.8px; font-weight:600; display:block; margin-bottom:4px;
}
.cfg input {
  background:var(--bg0); border:1px solid var(--border);
  color:var(--text); padding:6px 10px; border-radius:5px; font-size:12px;
}
.cfg input:focus { border-color:var(--accent); outline:none; }
.w-tok { width:260px; } .w-sm { width:65px; text-align:center; }
.taxa-pill {
  background:var(--bg3); padding:6px 12px; border-radius:5px;
  font-size:11px; color:var(--accent2); font-weight:500; align-self:flex-end;
}

.status-bar {
  padding:8px 24px; background:var(--bg0);
  display:flex; justify-content:space-between; align-items:center;
  border-bottom:1px solid var(--border); font-size:11px;
}
.dot { width:7px; height:7px; border-radius:50%; display:inline-block; margin-right:5px; }
.dot.on { background:var(--green); box-shadow:0 0 6px var(--green); animation:pulse 2s infinite; }
.dot.off { background:var(--text3); }
@keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.3} }
.spin {
  display:inline-block; width:11px; height:11px;
  border:2px solid var(--bg3); border-top-color:var(--accent);
  border-radius:50%; animation:sp .7s linear infinite;
  margin-left:6px; vertical-align:middle;
}
@keyframes sp { to{transform:rotate(360deg)} }
.timer span { color:var(--accent2); font-weight:600; }

.main { padding:16px 24px; }

.cards { display:grid; grid-template-columns:repeat(4,1fr); gap:10px; margin-bottom:16px; }
.card {
  background:var(--bg1); border:1px solid var(--border);
  border-radius:8px; padding:14px 16px;
}
.card .lbl { font-size:9px; color:var(--text3); text-transform:uppercase; letter-spacing:.7px; font-weight:600; }
.card .val { font-size:26px; font-weight:800; margin-top:4px; letter-spacing:-1px; }
.c-text { color:var(--text); } .c-green { color:var(--green); }
.c-accent { color:var(--accent2); } .c-yellow { color:var(--yellow); }

/* AutoCut toggle - bigger, clearer */
.ac-toggle {
  display:inline-flex; align-items:center; gap:8px; cursor:pointer;
  user-select:none;
}
.ac-toggle input { display:none; }
.ac-track {
  width:40px; height:22px; border-radius:11px;
  background:#2a1520; border:2px solid #5a2030;
  position:relative; transition:all .25s;
}
.ac-track:after {
  content:''; position:absolute; width:16px; height:16px;
  top:1px; left:1px; border-radius:50%;
  background:var(--red); transition:all .25s;
  box-shadow:0 0 4px rgba(214,48,49,.5);
}
.ac-toggle input:checked + .ac-track {
  background:#0a2a20; border-color:#0a5a3a;
}
.ac-toggle input:checked + .ac-track:after {
  transform:translateX(18px);
  background:var(--green);
  box-shadow:0 0 6px rgba(0,184,148,.6);
}
.ac-label {
  font-size:10px; font-weight:600; letter-spacing:.3px;
  min-width:22px;
}
.ac-on { color:var(--green2); }
.ac-off { color:var(--red2); }

/* Filters */
.filters {
  display:flex; gap:6px; flex-wrap:wrap; margin-bottom:12px;
}
.fbtn {
  padding:5px 14px; border:1px solid var(--border); border-radius:6px;
  background:var(--bg1); color:var(--text3); font-size:11px; cursor:pointer;
  font-weight:500; transition:all .15s;
}
.fbtn:hover { background:var(--bg3); color:var(--text2); }
.fbtn.active { background:var(--accent); color:#fff; border-color:var(--accent); }
.fbtn .cnt { font-weight:700; margin-left:4px; opacity:.7; }

/* Toolbar */
.tbar {
  display:flex; justify-content:space-between; align-items:center;
  margin-bottom:8px;
}
.tbar-left { display:flex; align-items:center; gap:12px; }
.tbar .lbl2 { font-size:11px; color:var(--text3); }
.btn-sm {
  padding:5px 14px; border:1px solid var(--border); border-radius:5px;
  background:var(--bg3); color:var(--text2); font-size:10px; cursor:pointer;
  font-weight:600; transition:all .15s;
}
.btn-sm:hover { background:var(--bg4); color:var(--text); }
.btn-sm.on { background:rgba(0,184,148,.15); color:var(--green2); border-color:rgba(0,184,148,.3); }
.btn-sm.off { background:rgba(214,48,49,.1); color:var(--red2); border-color:rgba(214,48,49,.2); }

/* Table */
.table-wrap {
  background:var(--bg1); border:1px solid var(--border);
  border-radius:8px; overflow-x:auto;
}
table { width:100%; border-collapse:collapse; font-size:12px; }
thead th {
  background:var(--bg2); padding:10px 12px; text-align:left;
  font-weight:600; color:var(--text3); text-transform:uppercase;
  font-size:9px; letter-spacing:.7px; white-space:nowrap;
  cursor:pointer; transition:color .15s;
  position:relative;
}
thead th:hover { color:var(--accent2); }
thead th.c { text-align:center; }
thead th .sort-arrow {
  font-size:8px; margin-left:3px; opacity:.4;
}
thead th.sorted .sort-arrow { opacity:1; color:var(--accent2); }
tbody tr { border-bottom:1px solid var(--border); transition:background .1s; }
tbody tr:last-child { border-bottom:none; }
tbody tr:hover { background:var(--bg2); }
tbody td { padding:9px 12px; vertical-align:middle; }
td.c { text-align:center; }

.ad-thumb {
  width:36px; height:36px; border-radius:5px;
  object-fit:cover; background:var(--bg3); flex-shrink:0;
}
.ad-txt { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; font-size:12px; max-width:220px; }

.mono {
  font-family:'JetBrains Mono','Consolas',monospace;
  font-variant-numeric:tabular-nums; font-size:11px;
}
.p-mine { color:var(--text); font-weight:600; }
.p-comp { color:var(--cyan); font-weight:500; }
.p-recv { color:var(--text2); }
.diff-pos { color:var(--red2); font-weight:600; }
.diff-neg { color:var(--green2); font-weight:600; }
.diff-zero { color:var(--text3); }

.pos-badge {
  display:inline-flex; align-items:center; justify-content:center;
  min-width:28px; padding:2px 8px; border-radius:4px;
  font-weight:700; font-size:12px;
}
.pos-1 { background:rgba(0,184,148,.15); color:var(--green2); }
.pos-2 { background:rgba(253,203,110,.12); color:var(--yellow); }
.pos-3 { background:rgba(225,112,85,.12); color:var(--orange); }
.pos-n { background:var(--bg3); color:var(--text3); }

.mp-wrap { display:flex; align-items:center; gap:4px; }
.mp-input {
  background:var(--bg0); border:1px solid var(--border);
  color:var(--yellow); padding:4px 6px; border-radius:4px 0 0 4px;
  width:80px; font-size:11px; text-align:right;
  font-family:'JetBrains Mono','Consolas',monospace;
  -moz-appearance:textfield;
}
.mp-input::-webkit-outer-spin-button,
.mp-input::-webkit-inner-spin-button { -webkit-appearance:none; margin:0; }
.mp-input:focus { border-color:var(--accent); outline:none; }
.mp-save {
  background:var(--bg3); border:1px solid var(--border); border-left:none;
  color:var(--text3); padding:4px 8px; border-radius:0 4px 4px 0;
  font-size:10px; cursor:pointer; font-weight:600; transition:all .15s;
  white-space:nowrap;
}
.mp-save:hover { background:var(--accent); color:#fff; border-color:var(--accent); }

.badge {
  padding:2px 8px; border-radius:12px;
  font-size:9px; font-weight:700; white-space:nowrap;
  text-transform:uppercase; letter-spacing:.4px;
}
.b-first { background:rgba(0,184,148,.12); color:var(--green2); }
.b-upd { background:rgba(108,92,231,.15); color:var(--accent2); }
.b-block { background:rgba(253,203,110,.12); color:var(--yellow); }
.b-wait { background:var(--bg3); color:var(--text3); }
.b-err { background:rgba(214,48,49,.12); color:var(--red2); }
.b-pend { background:rgba(0,206,201,.12); color:var(--cyan); animation:pulse 1.5s infinite; }

.empty-msg { text-align:center; padding:40px 20px; color:var(--text3); font-size:12px; }

/* Log */
.log-panel {
  margin-top:16px; background:var(--bg1);
  border-radius:8px; border:1px solid var(--border);
}
.log-hdr {
  padding:10px 16px; font-weight:600; font-size:10px;
  border-bottom:1px solid var(--border);
  display:flex; justify-content:space-between; color:var(--text3);
  text-transform:uppercase; letter-spacing:.5px;
}
.log-hdr .clr { cursor:pointer; color:var(--text3); font-weight:400; text-transform:none; letter-spacing:0; }
.log-hdr .clr:hover { color:var(--text); }
.log-body {
  max-height:150px; overflow-y:auto; padding:8px 16px;
  font-family:'JetBrains Mono','Consolas',monospace; font-size:10px;
}
.log-body::-webkit-scrollbar { width:3px; }
.log-body::-webkit-scrollbar-thumb { background:var(--bg3); border-radius:2px; }
.log-e { padding:2px 0; color:var(--text3); }
.log-e.success { color:var(--green); }
.log-e.error { color:var(--red2); }
.log-e .t { opacity:.4; margin-right:8px; }

@media (max-width:900px) {
  .cards { grid-template-columns:repeat(2,1fr); }
  .config-bar { flex-direction:column; }
}
</style>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;600&display=swap" rel="stylesheet">
</head>
<body>

<div class="header">
  <div style="display:flex;align-items:baseline">
    <h1><span>droper</span> price bot</h1>
    <span class="ver">v2.1</span>
  </div>
  <div class="controls">
    <button class="btn btn-scan" onclick="scan()" id="btnScan">Varrer Agora</button>
    <button class="btn btn-start" onclick="toggle()" id="btnToggle">Iniciar Bot</button>
  </div>
</div>

<div class="config-bar">
  <div class="cfg">
    <label>Taxa %</label>
    <input type="number" id="cfgTaxa" class="w-sm" value="13" min="0" max="100" />
  </div>
  <div class="cfg">
    <label>Intervalo (min)</label>
    <input type="number" id="cfgInt" class="w-sm" value="2" min="1" max="60" />
  </div>
  <div class="taxa-pill" id="taxaInfo">Recebe 87%</div>
</div>

<div class="status-bar">
  <div>
    <span class="dot off" id="dot"></span>
    <span id="stTxt">Parado</span>
    <span class="spin" id="spinner" style="display:none"></span>
  </div>
  <div class="timer" id="timer"></div>
</div>

<div class="main">
  <div class="cards">
    <div class="card"><div class="lbl">Anúncios</div><div class="val c-text" id="sT">—</div></div>
    <div class="card"><div class="lbl">Mais Baratos</div><div class="val c-green" id="sC">—</div></div>
    <div class="card"><div class="lbl">Atualizados</div><div class="val c-accent" id="sU">—</div></div>
    <div class="card"><div class="lbl">Bloqueados</div><div class="val c-yellow" id="sB">—</div></div>
  </div>

  <div class="filters" id="filters"></div>

  <div class="tbar">
    <div class="tbar-left">
      <span class="lbl2" id="tblCount"></span>
    </div>
    <div style="display:flex;gap:6px">
      <button class="btn-sm on" onclick="allAutocut(true)">Ligar Todos</button>
      <button class="btn-sm off" onclick="allAutocut(false)">Desligar Todos</button>
    </div>
  </div>

  <div class="table-wrap">
    <table>
      <thead><tr>
        <th style="width:36px;cursor:default"></th>
        <th data-sort="nome">Nome <span class="sort-arrow">▲▼</span></th>
        <th class="c" data-sort="tamanho">Tam <span class="sort-arrow">▲▼</span></th>
        <th class="c" data-sort="position">Pos <span class="sort-arrow">▲▼</span></th>
        <th class="c" data-sort="visitas">Visitas <span class="sort-arrow">▲▼</span></th>
        <th data-sort="preco">Seu Preço <span class="sort-arrow">▲▼</span></th>
        <th data-sort="competitorPrice">Concorrência <span class="sort-arrow">▲▼</span></th>
        <th data-sort="diff">Diferença <span class="sort-arrow">▲▼</span></th>
        <th data-sort="recv">Você Recebe <span class="sort-arrow">▲▼</span></th>
        <th data-sort="payout">Payout Atual <span class="sort-arrow">▲▼</span></th>
        <th>Mín. Receber</th>
        <th class="c">AutoCut</th>
        <th data-sort="status">Status <span class="sort-arrow">▲▼</span></th>
      </tr></thead>
      <tbody id="tbody">
        <tr><td colspan="13" class="empty-msg">Clique em "Varrer Agora" para carregar seus anúncios</td></tr>
      </tbody>
    </table>
  </div>

  <div class="log-panel">
    <div class="log-hdr">
      <span>Log</span>
      <span class="clr" onclick="document.getElementById('logB').innerHTML=''">limpar</span>
    </div>
    <div class="log-body" id="logB"></div>
  </div>
</div>

<script>
let running=false, cdTimer=null, countdown=0;
let allResults=[], currentFilter='all', sortCol='position', sortDir=1;
let lastTaxa=0.13, lastAC={}, lastMP={};

async function api(path,body){
  const opts=body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{};
  return(await fetch(path,opts)).json();
}

function saveCfg(){
  api('/api/config',{
    taxa:document.getElementById('cfgTaxa').value,
    interval:document.getElementById('cfgInt').value
  });
}
document.getElementById('cfgTaxa').addEventListener('change',function(){
  document.getElementById('taxaInfo').textContent='Recebe '+(100-parseFloat(this.value))+'%';
  saveCfg();
});
document.getElementById('cfgInt').addEventListener('change',saveCfg);

// ── Sorting ──
document.querySelectorAll('th[data-sort]').forEach(th=>{
  th.addEventListener('click',()=>{
    const col=th.dataset.sort;
    if(sortCol===col) sortDir*=-1;
    else { sortCol=col; sortDir=1; }
    document.querySelectorAll('th').forEach(t=>t.classList.remove('sorted'));
    th.classList.add('sorted');
    renderTable();
  });
});

function sortResults(arr){
  return [...arr].sort((a,b)=>{
    let va=a[sortCol], vb=b[sortCol];
    if(sortCol==='recv'){ va=a.preco*(1-lastTaxa); vb=b.preco*(1-lastTaxa); }
    if(sortCol==='payout'){ va=a.competitorPrice>0?(a.competitorPrice-1)*(1-lastTaxa):0; vb=b.competitorPrice>0?(b.competitorPrice-1)*(1-lastTaxa):0; }
    if(sortCol==='nome' || sortCol==='tamanho' || sortCol==='status'){
      return (va||'').localeCompare(vb||'')*sortDir;
    }
    return ((va||0)-(vb||0))*sortDir;
  });
}

// ── Filters ──
function setFilter(f){
  currentFilter=f;
  document.querySelectorAll('.fbtn').forEach(b=>b.classList.toggle('active',b.dataset.filter===f));
  renderTable();
}

function filterResults(arr){
  if(currentFilter==='all') return arr;
  if(currentFilter==='first') return arr.filter(r=>r.status==='first');
  if(currentFilter==='losing') return arr.filter(r=>r.position>1 && r.status!=='error');
  if(currentFilter==='waiting') return arr.filter(r=>r.status==='waiting');
  if(currentFilter==='error') return arr.filter(r=>r.status==='error');
  if(currentFilter==='autocut') return arr.filter(r=>lastAC[String(r.adId)]);
  return arr;
}

function buildFilters(){
  const counts={all:allResults.length, first:0, losing:0, waiting:0, error:0, autocut:0};
  allResults.forEach(r=>{
    if(r.status==='first') counts.first++;
    if(r.position>1 && r.status!=='error') counts.losing++;
    if(r.status==='waiting') counts.waiting++;
    if(r.status==='error') counts.error++;
    if(lastAC[String(r.adId)]) counts.autocut++;
  });
  const labels={all:'Todos',first:'1º Lugar',losing:'Perdendo',waiting:'Aguardando',error:'Erros',autocut:'AutoCut ON'};
  document.getElementById('filters').innerHTML=Object.keys(labels).map(k=>
    '<button class="fbtn'+(currentFilter===k?' active':'')+'" data-filter="'+k+'" onclick="setFilter(\''+k+'\')">'+
    labels[k]+'<span class="cnt">'+counts[k]+'</span></button>'
  ).join('');
}

// ── Render ──
function renderTable(){
  const filtered=filterResults(allResults);
  const sorted=sortResults(filtered);
  document.getElementById('tblCount').textContent=sorted.length+' de '+allResults.length+' anúncios';

  if(!sorted.length){
    document.getElementById('tbody').innerHTML='<tr><td colspan="13" class="empty-msg">'+(allResults.length?'Nenhum anúncio neste filtro':'Clique em "Varrer Agora"')+'</td></tr>';
    return;
  }

  document.getElementById('tbody').innerHTML=sorted.map(r=>{
    const recv=(r.preco*(1-lastTaxa)).toFixed(2);
    const mp=lastMP[String(r.adId)]||'';
    const isAC=lastAC[String(r.adId)]||false;

    let posBadge='—';
    if(r.position>0){
      const cls=r.position===1?'pos-1':r.position===2?'pos-2':r.position===3?'pos-3':'pos-n';
      posBadge='<span class="pos-badge '+cls+'">'+r.position+'º</span>';
    }

    let diffHtml='—';
    if(r.competitorPrice>0){
      const d=r.diff;
      if(d>0) diffHtml='<span class="diff-pos mono">+R$ '+d.toFixed(2)+'</span>';
      else if(d<0) diffHtml='<span class="diff-neg mono">-R$ '+Math.abs(d).toFixed(2)+'</span>';
      else diffHtml='<span class="diff-zero mono">R$ 0</span>';
    }

    const compHtml=r.competitorPrice>0?'<span class="mono p-comp">R$ '+r.competitorPrice.toFixed(2)+'</span>':'<span style="color:var(--text3)">—</span>';

    let badge='';
    if(r.status==='first') badge='<span class="badge b-first">mais barato</span>';
    else if(r.status==='updated') badge='<span class="badge b-upd">atualizado</span>';
    else if(r.status==='blocked') badge='<span class="badge b-block">bloqueado</span>';
    else if(r.status==='waiting') badge='<span class="badge b-wait">aguardando</span>';
    else if(r.status==='error') badge='<span class="badge b-err">erro</span>';
    else badge='<span class="badge b-wait">—</span>';

    const foto=r.foto?'<img class="ad-thumb" src="'+r.foto+'" onerror="this.style.display=\'none\'"/>':'';

    const acLabel=isAC?'<span class="ac-label ac-on">ON</span>':'<span class="ac-label ac-off">OFF</span>';

    return '<tr>'+
      '<td>'+foto+'</td>'+
      '<td><div class="ad-txt" title="'+r.nome+'">'+r.nome+'</div></td>'+
      '<td class="c"><strong>'+r.tamanho+'</strong></td>'+
      '<td class="c">'+posBadge+'</td>'+
      '<td class="c" style="color:var(--text2)">'+r.visitas+'</td>'+
      '<td><span class="mono p-mine">R$ '+r.preco.toFixed(2)+'</span></td>'+
      '<td>'+compHtml+'</td>'+
      '<td>'+diffHtml+'</td>'+
      '<td><span class="mono p-recv">R$ '+recv+'</span></td>'+
      '<td>'+(r.competitorPrice>0?'<span class="mono" style="color:var(--yellow)">R$ '+((r.competitorPrice-1)*(1-lastTaxa)).toFixed(2)+'</span>':'<span style="color:var(--text3)">—</span>')+'</td>'+
      '<td><div class="mp-wrap"><input type="text" class="mp-input" id="mp_'+r.adId+'" value="'+mp+'" placeholder="0"/><button class="mp-save" onclick="setMin('+r.adId+',document.getElementById(\'mp_'+r.adId+'\').value)">OK</button></div></td>'+
      '<td class="c"><label class="ac-toggle"><input type="checkbox" '+(isAC?'checked':'')+' onchange="setAC('+r.adId+',this.checked)"/><span class="ac-track"></span></label>'+acLabel+'</td>'+
      '<td>'+badge+'</td></tr>';
  }).join('');
}

async function loadState(){
  try{
    const st=await api('/api/state');
    running=st.running;
    lastTaxa=st.taxa;
    lastAC=st.autocut||{};
    lastMP=st.min_prices||{};

    document.getElementById('dot').className='dot '+(running?'on':'off');
    document.getElementById('btnToggle').textContent=running?'Parar Bot':'Iniciar Bot';
    document.getElementById('btnToggle').className='btn '+(running?'btn-stop':'btn-start');
    document.getElementById('spinner').style.display=st.scanning?'inline-block':'none';
    document.getElementById('stTxt').textContent=st.scanning?'Varrendo...':(running?'Ativo':'Parado');

    const s=st.stats;
    document.getElementById('sT').textContent=s.total||'—';
    document.getElementById('sC').textContent=s.cheapest||'—';
    document.getElementById('sU').textContent=s.updated||'—';
    document.getElementById('sB').textContent=s.blocked||'—';

    if(st.results.length>0){
      allResults=st.results;
      buildFilters();
      renderTable();
    }

    document.getElementById('logB').innerHTML=st.logs.map(l=>
      '<div class="log-e '+l.type+'"><span class="t">['+l.time+']</span>'+l.msg+'</div>'
    ).join('');
  }catch(e){console.error(e);}
}

async function setMin(id,val){await api('/api/set_min_price',{adId:id,value:parseFloat(val)||0});}
async function setAC(id,on){
  lastAC[String(id)]=on;
  await api('/api/set_autocut',{adId:id,enabled:on});
  buildFilters();
  renderTable();
}
async function allAutocut(on){
  await api('/api/set_all_autocut',{enabled:on});
  allResults.forEach(r=>lastAC[String(r.adId)]=on);
  buildFilters();
  renderTable();
}

async function scan(){
  document.getElementById('btnScan').disabled=true;
  await api('/api/scan',{});
  const checker=setInterval(async()=>{
    await loadState();
    const st=await api('/api/state');
    if(!st.scanning){clearInterval(checker);document.getElementById('btnScan').disabled=false;}
  },2000);
}

async function toggle(){
  if(running){
    await api('/api/stop',{});
    if(cdTimer){clearInterval(cdTimer);cdTimer=null;}
    document.getElementById('timer').textContent='';
  }else{
    saveCfg();
    await api('/api/start',{});
    const intMin=parseInt(document.getElementById('cfgInt').value);
    countdown=intMin*60;
    if(cdTimer)clearInterval(cdTimer);
    cdTimer=setInterval(()=>{
      countdown--;
      if(countdown<=0)countdown=parseInt(document.getElementById('cfgInt').value)*60;
      const m=Math.floor(countdown/60),s=countdown%60;
      document.getElementById('timer').innerHTML='Próxima em <span>'+m+':'+String(s).padStart(2,'0')+'</span>';
    },1000);
  }
  await loadState();
}

(async function(){
  const st=await api('/api/state');
  document.getElementById('cfgTaxa').value=Math.round(st.taxa*100);
  document.getElementById('cfgInt').value=Math.round(st.interval/60);
  document.getElementById('taxaInfo').textContent='Recebe '+(100-Math.round(st.taxa*100))+'%';
  await loadState();
  setInterval(loadState,5000);
})();
</script>
</body>
</html>"""

# Init on import (needed for gunicorn)
load_config()
load_results()

if __name__ == "__main__":
    print("=" * 50)
    print("  Droper Price Bot v2.1")
    print("  Acesse: http://localhost:5000")
    print("=" * 50)
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=False)
