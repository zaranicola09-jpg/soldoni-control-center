#!/usr/bin/env python3
"""
BOT SOLDONI — Pipeline automatica a 0 EUR/mese per CENTRALE DI CONTROLLO SOLDONI
- Google Places API (New): SOLO Text Search Enterprise (1 chiamata = 20 aziende complete)
- Blocco di sicurezza interno: max 900 chiamate/mese (sotto la soglia gratuita di 1.000)
- Check HTTP/SSL locale a costo 0 EUR
- Scoring + Script WhatsApp via Gemini API Free Tier (con fallback deterministico)
- Deduplica rigorosa + iniezione diretta in index.html (schema EMBED.clients) + export CSV 25 colonne
"""

import csv
import datetime
import json
import os
import re
import time
import urllib.parse
import requests

# --- CONFIGURAZIONE DI SICUREZZA ---
HTML_FILE = os.getenv("HTML_FILE", "index.html")
QUEUE_FILE = os.getenv("QUEUE_FILE", "citta_target.json")
STATE_FILE = os.getenv("STATE_FILE", "quota_state.json")
CSV_OUT = os.getenv("CSV_OUT", "ultimo_blocco_lead.csv")

MAX_CALLS_PER_RUN = int(os.getenv("MAX_CALLS_PER_RUN", "10"))      # Default 10/giorno (~40-50 lead/giorno)
MAX_CALLS_PER_MONTH = int(os.getenv("MAX_CALLS_PER_MONTH", "900")) # Margine di 100 sotto i 1.000 gratis
MIN_RATING = float(os.getenv("MIN_RATING", "3.9"))

PLACES_API_KEY = os.getenv("GOOGLE_PLACES_API_KEY", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"

# FieldMask BLINDATO sullo SKU "Text Search Enterprise" (esclude reviews/editorialSummary -> NO Atmosphere!)
ENTERPRISE_FIELD_MASK = ",".join([
    "places.id",
    "places.displayName",
    "places.formattedAddress",
    "places.internationalPhoneNumber",
    "places.nationalPhoneNumber",
    "places.websiteUri",
    "places.rating",
    "places.userRatingCount",
    "places.regularOpeningHours.weekdayDescriptions",
    "places.googleMapsUri",
    "places.businessStatus",
    "places.primaryTypeDisplayName",
])

SOCIAL_DOMAINS = (
    "facebook.com", "fb.com", "m.facebook.com", "instagram.com",
    "tiktok.com", "linktr.ee", "allmylinks.com", "bio.link", "taplink.cc"
)
PORTAL_DOMAINS = (
    "booking.com", "airbnb.", "bed-and-breakfast.it", "beb.it", "tripadvisor.",
    "thefork.", "deliveroo.", "glovoapp.", "justeat.", "fresha.com", "uala.it",
    "treatwell.", "wixsite.com", "sites.google.com", "mybusiness.site",
    "mystrikingly.com", "site123.me", "canva.site", "paginegialle.it",
    "virgilio.it", "eatbu.com", "unomenu.it", "jmenu.it", "qodeup.com",
    "scoutmenu.it", "appsheet.com", "qrco.de", "kross.travel", "direct-book.com",
    "reservio.com", "resurva.com", "belforce.it", "oltrecity.com", "gmaps.top",
    "venere.pw"
)
CHAIN_KEYWORDS = (
    "mcdonald", "burger king", "kfc", "starbucks", "lidl", "eurospin", "conad",
    "esselunga", "carrefour", "decathlon", "mediaworld", "unieuro", "leroy merlin",
    "poste italiane", "intesa sanpaolo", "unicredit", "old wild west", "roadhouse",
    "sushiko", "poke house", "tigotà", "acqua & sapone"
)
HIGH_TICKET_KEYS = (
    "dent", "osteop", "fisioter", "medic", "clinic", "ediliz", "costruz",
    "ristrutt", "idraul", "termo", "clima", "impiant", "b&b", "affittac",
    "hotel", "hospitality", "guest", "estetic", "beauty", "officin", "meccanic"
)

CSV_COLS = [
    "ID", "Priorita", "Score", "Nome_Attivita", "Nicchia", "Citta_Indirizzo",
    "Telefono_Contatto", "Canali_Social", "Stato_Sito_Web", "Gancio_Commerciale",
    "Script_Outreach", "Stato_Contatto", "Note", "Prezzo", "Rate", "Inizio",
    "Pagamenti", "Ultimo_Contatto", "Tier", "Rating", "Recensioni",
    "Angolo_ROI", "Orari", "Maps_URL", "Canale"
]


def nrm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def phone_key(s: str) -> str:
    d = re.sub(r"\D", "", s or "")
    return d[-9:] if len(d) >= 6 else ""


def is_mobile(tel: str) -> bool:
    d = re.sub(r"\D", "", tel or "")
    if d.startswith("39"):
        d = d[2:]
    return d.startswith("3") and len(d) >= 9


def load_state() -> dict:
    cur_month = datetime.date.today().strftime("%Y-%m")
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            st = json.load(f)
    else:
        st = {"month": cur_month, "calls_used": 0, "queue_index": 0}
    if st.get("month") != cur_month:
        st["month"] = cur_month
        st["calls_used"] = 0
    return st


def save_state(st: dict) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=2)


def load_html_data():
    with open(HTML_FILE, "r", encoding="utf-8") as f:
        html = f.read()
    m1, m2 = "/*DATA*/", "/*END*/"
    a = html.index(m1)
    b = html.index(m2, a)
    data = json.loads(html[a + len(m1):b])
    return html, a, b, data


def save_html_data(html: str, a: int, b: int, data: dict) -> None:
    m1 = "/*DATA*/"
    data["ts"] = max(int(data.get("ts", 0)) + 100000, int(time.time() * 1000))
    payload = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
    updated = html[:a + len(m1)] + payload + html[b:]
    with open(HTML_FILE, "w", encoding="utf-8") as f:
        f.write(updated)


def classify_website(url: str):
    """Restituisce (qualificato: bool, stato_web: str, social: str, gap_points: int)."""
    if not url:
        return True, "Assente", "", 28

    u = url.strip()
    low = u.lower()
    host = urllib.parse.urlparse(u if "://" in u else "http://" + u).netloc.lower()

    if any(dom in host or dom in low for dom in SOCIAL_DOMAINS):
        if "instagram" in low:
            return True, f"Solo Instagram ({host})", "Instagram", 26
        if "facebook" in low or "fb.com" in low:
            return True, f"Solo Facebook ({host})", "Facebook", 26
        return True, f"Solo link social ({host})", "Link in bio", 25

    if any(dom in host or dom in low for dom in PORTAL_DOMAINS) or low.endswith(".pdf"):
        return True, f"Portale/link esterno ({host})", "", 24

    if low.startswith("http://"):
        try:
            r = requests.head(u, timeout=5, allow_redirects=True, headers={"User-Agent": "Mozilla/5.0"})
            final_url = (r.url or "").lower()
            if r.status_code >= 400:
                return True, f"Sito non raggiungibile ({host})", "", 27
            if final_url.startswith("http://"):
                return True, f"Sito HTTP non sicuro ({host})", "", 22
            return False, f"HTTPS attivo ({host})", "", 0
        except Exception:
            return True, f"Sito HTTP non sicuro / SSL assente ({host})", "", 22

    try:
        r = requests.head(u, timeout=5, allow_redirects=True, headers={"User-Agent": "Mozilla/5.0"})
        if r.status_code >= 500 or r.status_code == 404:
            return True, f"Sito con errore {r.status_code} ({host})", "", 25
        return False, f"HTTPS attivo ({host})", "", 0
    except requests.exceptions.SSLError:
        return True, f"Certificato SSL non valido ({host})", "", 23
    except Exception:
        return True, f"Sito irraggiungibile ({host})", "", 24


def places_text_search(query: str) -> list:
    url = "https://places.googleapis.com/v1/places:searchText"
    headers = {
        "Content-Type": "application/json",
        "X-Goog-Api-Key": PLACES_API_KEY,
        "X-Goog-FieldMask": ENTERPRISE_FIELD_MASK,
    }
    body = {
        "textQuery": query,
        "languageCode": "it",
        "regionCode": "IT",
        "pageSize": 20,
    }
    resp = requests.post(url, headers=headers, json=body, timeout=20)
    resp.raise_for_status()
    return resp.json().get("places", [])


def compute_score(gap_pts: int, nicchia: str, rating: float, reviews: int, mobile: bool) -> int:
    score = gap_pts
    n_low = (nicchia or "").lower()
    score += 24 if any(k in n_low for k in HIGH_TICKET_KEYS) else 19
    if reviews >= 300:
        score += 22
    elif reviews >= 100:
        score += 19
    elif reviews >= 40:
        score += 16
    else:
        score += 12
    if rating >= 4.7:
        score += 13
    elif rating >= 4.4:
        score += 10
    else:
        score += 7
    score += 8 if mobile else 4
    return min(96, max(68, score))


def fallback_copy(item: dict) -> dict:
    nome = item["nome"]
    citta = item["citta"]
    rev = item["reviews"]
    rat = item["rating"]
    web = item["web"]
    gancio = f"{rev} recensioni ({rat}★) a {citta}, ma stato web: {web}."
    roi = f"Sito professionale mobile-first ottimizzato per Google su {citta} con contatto rapido WhatsApp."
    script = (
        f"Ciao! Complimenti per le {rev} recensioni a {rat} stelle su {citta}. "
        f"Ho notato però che su Google risultate con {web.lower()}: ho buttato giù una bozza veloce "
        f"su misura per {nome} per portarvi richieste dirette — posso girarvela qui?"
    )
    return {"gancio": gancio, "roi": roi, "script": script}


def enrich_with_gemini(batch: list) -> dict:
    """Chiama Gemini 2.5 Flash (Free Tier) in batch per scrivere gancio, roi e script WhatsApp naturali."""
    if not GEMINI_API_KEY or not batch:
        return {}
    prompt_items = [
        {
            "id": x["id"], "nome": x["nome"], "citta": x["citta"],
            "nicchia": x["nicchia"], "rating": x["rating"],
            "reviews": x["reviews"], "web": x["web"]
        }
        for x in batch
    ]
    prompt = (
        "Sei un consulente web italiano che contatta PMI locali su WhatsApp senza sembrare spam. "
        "Per ogni attività nel JSON seguente, restituisci SOLO un array JSON valido (nessun testo fuori dal JSON) "
        "con oggetti aventi esattamente queste chiavi: id, gancio (1 frase secca sul problema web/soldi persi), "
        "roi (1 frase concreta su come un sito moderno porta clienti diretti), "
        "script (messaggio WhatsApp umano, max 35 parole, che cita le recensioni/città e chiude offrendo una mini-bozza).\n"
        + json.dumps(prompt_items, ensure_ascii=False)
    )
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_API_KEY}"
    body = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"responseMimeType": "application/json", "temperature": 0.4}
    }
    try:
        r = requests.post(url, json=body, timeout=45)
        r.raise_for_status()
        txt = r.json()["candidates"][0]["content"]["parts"][0]["text"]
        arr = json.loads(txt)
        return {o["id"]: o for o in arr if isinstance(o, dict) and o.get("id")}
    except Exception as ex:
        print(f"[WARN] Gemini enrichment fallback attivo: {ex}")
        return {}


def notify_telegram(msg: str) -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML"},
            timeout=15,
        )
    except Exception as ex:
        print(f"[WARN] Telegram fallito: {ex}")


def export_csv(leads: list) -> None:
    with open(CSV_OUT, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(CSV_COLS)
        for l in leads:
            w.writerow([
                l["id"], l["prio"], l["score"], l["nome"], l["nicchia"],
                l["indirizzo"], l["tel"], l["social"], l["web"], l["gancio"],
                l["script"], "Da contattare", l["note"], l["prezzo"], l["rate"],
                l["inizio"], "", "", l["tier"], l["rating"], l["reviews"],
                l["roi"], l["orari"], l["maps"], l["canale"]
            ])


def main():
    state = load_state()
    html, a, b, data = load_html_data()
    existing = data.get("clients", [])

    with open(QUEUE_FILE, "r", encoding="utf-8") as f:
        queue = json.load(f)

    if DRY_RUN:
        print(f"[DRY RUN] HTML valido: {len(existing)} schede | Coda: {len(queue)} query | Chiamate mese: {state['calls_used']}/{MAX_CALLS_PER_MONTH}")
        return

    if not PLACES_API_KEY:
        raise SystemExit("ERRORE: imposta il secret GOOGLE_PLACES_API_KEY.")

    if state["calls_used"] >= MAX_CALLS_PER_MONTH:
        msg = f"Stop sicurezza: raggiunte {state['calls_used']}/{MAX_CALLS_PER_MONTH} chiamate gratis questo mese."
        print(msg)
        notify_telegram(msg)
        return

    existing_ids = {c.get("id") for c in existing}
    existing_names = {nrm(c.get("nome")) for c in existing}
    existing_phones = {phone_key(c.get("tel")) for c in existing if phone_key(c.get("tel"))}

    today_str = datetime.date.today().isoformat()
    remaining_month = MAX_CALLS_PER_MONTH - state["calls_used"]
    calls_budget = min(MAX_CALLS_PER_RUN, remaining_month)

    candidates = []
    calls_made = 0

    for _ in range(calls_budget):
        if state["queue_index"] >= len(queue):
            print("Tutte le query in citta_target.json sono state completate!")
            break
        task = queue[state["queue_index"]]
        state["queue_index"] += 1
        print(f"[{calls_made+1}/{calls_budget}] Cerco: {task['query']}")
        try:
            places = places_text_search(task["query"])
            calls_made += 1
            state["calls_used"] += 1
        except Exception as ex:
            print(f"  [ERR] Query saltata: {ex}")
            break

        prefix = re.sub(r"[^a-z]", "", task["citta"].lower())[:3] or "srd"
        for p in places:
            if p.get("businessStatus") not in (None, "OPERATIONAL"):
                continue
            nome = (p.get("displayName") or {}).get("text", "").strip()
            if not nome or any(ch in nome.lower() for ch in CHAIN_KEYWORDS):
                continue
            tel = (p.get("internationalPhoneNumber") or p.get("nationalPhoneNumber") or "").strip()
            if not tel:
                continue
            rating = float(p.get("rating") or 0)
            reviews = int(p.get("userRatingCount") or 0)
            if rating < MIN_RATING or reviews < 10:
                continue

            kn, kp = nrm(nome), phone_key(tel)
            if kn in existing_names or (kp and kp in existing_phones):
                continue

            ok, web_status, social, gap_pts = classify_website(p.get("websiteUri", ""))
            if not ok:
                continue

            addr = (p.get("formattedAddress") or f"09100 {task['citta']} CA").replace(", Italia", "").strip()
            orari_list = (p.get("regularOpeningHours") or {}).get("weekdayDescriptions") or []
            orari = "; ".join(orari_list[:7])[:160] if orari_list else "Non indicati su Maps"
            mob = is_mobile(tel)
            score = compute_score(gap_pts, task["nicchia"], rating, reviews, mob)
            tier = "S" if score >= 85 else ("A" if score >= 70 else "B")

            idx = 1
            while f"{prefix}-b{idx:02d}" in existing_ids:
                idx += 1
            lid = f"{prefix}-b{idx:02d}"

            existing_ids.add(lid)
            existing_names.add(kn)
            if kp:
                existing_phones.add(kp)

            candidates.append({
                "id": lid,
                "nome": nome[:80],
                "tel": tel,
                "stato": "lead",
                "prezzo": 500,
                "rate": 3,
                "inizio": today_str,
                "pag": [],
                "tier": tier,
                "score": score,
                "prio": "Alta" if tier == "S" else "Media-Alta",
                "nicchia": task["nicchia"],
                "indirizzo": addr,
                "rating": round(rating, 1),
                "reviews": reviews,
                "web": web_status,
                "social": social,
                "orari": orari,
                "canale": "WhatsApp + Chiamata" if mob else "Chiamata",
                "maps": p.get("googleMapsUri", ""),
                "citta": task["citta"],
            })

    # Arricchimento copy con Gemini API in batch da 15
    enriched = {}
    for i in range(0, len(candidates), 15):
        enriched.update(enrich_with_gemini(candidates[i:i + 15]))
        time.sleep(1)

    new_leads = []
    for c in candidates:
        ai = enriched.get(c["id"]) or fallback_copy(c)
        c["gancio"] = str(ai.get("gancio") or fallback_copy(c)["gancio"]).strip()
        c["roi"] = str(ai.get("roi") or fallback_copy(c)["roi"]).strip()
        c["script"] = str(ai.get("script") or fallback_copy(c)["script"]).strip()
        c["note"] = (
            f"{c['nicchia']}. {c['indirizzo']}. {c['rating']} stelle su Google "
            f"({c['reviews']} recensioni). Web: {c['web']}. Score {c['score']}/100. TIER {c['tier']}"
        )
        c.pop("citta", None)
        new_leads.append(c)

    if new_leads:
        data["clients"] = existing + new_leads
        save_html_data(html, a, b, data)
        export_csv(new_leads)

    save_state(state)

    tier_s_cnt = sum(1 for x in new_leads if x["tier"] == "S")
    summary = (
        f"<b>CENTRALE SOLDONI — Aggiornamento giornaliero</b>\n"
        f"+{len(new_leads)} nuovi lead aggiunti ({tier_s_cnt} Tier S €)\n"
        f"Totale in Centrale: {len(data['clients'])} schede\n"
        f"Chiamate Places mese: {state['calls_used']}/{MAX_CALLS_PER_MONTH} (0,00 €)"
    )
    print(summary.replace("<b>", "").replace("</b>", ""))
    notify_telegram(summary)


if __name__ == "__main__":
    main()
