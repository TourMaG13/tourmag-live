#!/usr/bin/env python3
"""
sync_rss.py — Import automatique des flux RSS vers Firestore
Exécuté par GitHub Actions toutes les 15 minutes.

Pour chaque événement actif (status != 'ended') ayant des flux RSS configurés,
le script parse les flux, dédoublonne par URL, et ajoute les nouveaux articles
dans la sous-collection `articles` de l'événement.

Mode « burst » — cadence rapide automatique pendant un live :
  Si au moins un événement est détecté « en cours » (status == 'live', ou
  aujourd'hui dans la fenêtre d'une phase, ou dans la fenêtre d'une expédition),
  le script boucle sur lui-même toutes BURST_INTERVAL secondes jusqu'à épuisement
  de BURST_MAX_SECONDS avant de rendre la main au prochain cron 15 min.
  Résultat : 1 run GitHub Actions couvre 12 min avec une sync toutes les 3 min
  quand c'est utile, et exit immédiatement sinon.

Variables d'environnement :
  FIREBASE_CREDENTIALS   — JSON du service account Firebase (requis)
  BURST_MAX_SECONDS      — Durée max du mode burst (défaut 720 = 12 min)
  BURST_INTERVAL         — Intervalle entre runs en burst (défaut 180 = 3 min)
  BACKFILL_CREATED_AT    — '1' pour backfill unique du champ created_at
"""

import os
import sys
import json
import time
import hashlib
import logging
from datetime import datetime, timezone, date
try:
    from zoneinfo import ZoneInfo  # Python 3.9+
except ImportError:
    ZoneInfo = None

import feedparser
import requests
import firebase_admin
from firebase_admin import credentials, firestore

CRONJOB_API_BASE = 'https://api.cron-job.org'

# ── Logging ──────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("sync_rss")

# ── Firebase init ────────────────────────────────────────────────────
def init_firebase():
    cred_json = os.environ.get("FIREBASE_CREDENTIALS")
    if not cred_json:
        log.error("FIREBASE_CREDENTIALS non défini")
        sys.exit(1)
    cred_dict = json.loads(cred_json)
    cred = credentials.Certificate(cred_dict)
    firebase_admin.initialize_app(cred)
    return firestore.client()

# ── Extraction d'image depuis un item feedparser ─────────────────────
def extract_image(entry):
    """Cherche une image dans l'ordre : enclosure, media_content, media_thumbnail, photo:imgsrc, img dans summary.
    Upgrade automatiquement les vignettes TourMaG (imagette → grande)."""
    import re

    def upgrade_tourmag(url):
        """Remplace 'imagette' par 'grande' dans les URLs TourMaG pour la HD."""
        if url and 'imagette' in url.lower():
            return re.sub(r'imagette', 'grande', url, flags=re.IGNORECASE)
        return url

    # Enclosures
    for enc in getattr(entry, 'enclosures', []):
        if enc.get('type', '').startswith('image'):
            return upgrade_tourmag(enc.get('href') or enc.get('url', ''))

    # media:content
    for mc in getattr(entry, 'media_content', []):
        if mc.get('medium') == 'image' or mc.get('type', '').startswith('image'):
            return upgrade_tourmag(mc.get('url', ''))

    # media:thumbnail
    for mt in getattr(entry, 'media_thumbnail', []):
        url = mt.get('url', '')
        if url:
            return upgrade_tourmag(url)

    # Fallback : chercher <img> dans le summary/description
    summary = getattr(entry, 'summary', '') or getattr(entry, 'description', '')
    if summary:
        match = re.search(r'<img[^>]+src=["\']([^"\']+)', summary, re.IGNORECASE)
        if match:
            return upgrade_tourmag(match.group(1))

    return ''

# ── Fetch og:image depuis la page de l'article ──────────────────────
def fetch_og_image(article_url):
    """Fetch la page de l'article et extrait l'og:image."""
    import re
    try:
        r = requests.get(article_url, timeout=8, headers={
            'User-Agent': 'TourMaG-Live-RSS-Bot/1.0'
        })
        if r.status_code != 200:
            return ''
        html = r.text[:50000]  # Limiter la taille parsée

        # og:image (property avant ou après content)
        m = re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)', html, re.IGNORECASE)
        if m:
            return m.group(1)
        m = re.search(r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']', html, re.IGNORECASE)
        if m:
            return m.group(1)

        # twitter:image fallback
        m = re.search(r'<meta[^>]+(?:name|property)=["\']twitter:image["\'][^>]+content=["\']([^"\']+)', html, re.IGNORECASE)
        if m:
            return m.group(1)
        m = re.search(r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:name|property)=["\']twitter:image["\']', html, re.IGNORECASE)
        if m:
            return m.group(1)
    except Exception as e:
        log.debug(f"og:image fetch failed for {article_url}: {e}")
    return ''

# ── Extraction auteur ────────────────────────────────────────────────
def extract_author(entry, feed_label=''):
    """Cherche l'auteur dans l'ordre : author, dc:creator, feed label."""
    author = getattr(entry, 'author', '') or ''
    if not author:
        # feedparser met dc:creator dans author_detail ou authors
        authors = getattr(entry, 'authors', [])
        if authors and authors[0].get('name'):
            author = authors[0]['name']
    return author.strip() or feed_label or 'RSS'

# ── Date de publication (datetime timezone-aware) ────────────────────
def get_published_datetime(entry):
    """Retourne un datetime timezone-aware représentant la date de publication
    de l'article, ou None si non parsable. Utilisé pour `created_at`.
    IMPORTANT : on renvoie None en fallback plutôt que now(), sinon un article
    ancien dont le flux RSS ne donne pas de pubDate correcte serait trié
    à la date du jour (= en haut), ce qui est faux."""
    parsed = getattr(entry, 'published_parsed', None) or getattr(entry, 'updated_parsed', None)
    if parsed:
        try:
            return datetime(*parsed[:6], tzinfo=timezone.utc)
        except Exception:
            pass
    return None

# ── Date formatée ────────────────────────────────────────────────────
def format_date(entry):
    """Parse la date de publication et retourne un format lisible."""
    parsed = getattr(entry, 'published_parsed', None) or getattr(entry, 'updated_parsed', None)
    months_fr = ['', 'janv.', 'févr.', 'mars', 'avr.', 'mai', 'juin',
                 'juil.', 'août', 'sept.', 'oct.', 'nov.', 'déc.']
    if parsed:
        try:
            dt = datetime(*parsed[:6], tzinfo=timezone.utc)
            return f"{dt.day} {months_fr[dt.month]} {dt.year}"
        except Exception:
            pass
    # Fallback : date du jour, correctement formatée en français
    now = datetime.now(timezone.utc)
    return f"{now.day} {months_fr[now.month]} {now.year}"

# ── Détection "événement en cours" ───────────────────────────────────
def _paris_now():
    """Retourne le datetime actuel en heure de Paris (fallback UTC si zoneinfo indispo)."""
    if ZoneInfo is not None:
        try:
            return datetime.now(ZoneInfo('Europe/Paris'))
        except Exception:
            pass
    # Fallback approximatif : UTC+1 (ignore DST)
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _hhmm_to_min(s):
    try:
        h, m = s.split(':')
        return int(h) * 60 + int(m)
    except Exception:
        return None


def event_is_live_now(event_data):
    """Vrai si l'événement est actuellement en cours, selon l'un des critères :
      1. status == 'live' (basculé à la main dans l'admin)
      2. rssSync.dateStart/dateEnd + hourStart/hourEnd (carte Rafraîchissement auto)
      3. aujourd'hui dans la fenêtre d'une phase (phases[].dateStart/dateEnd)
      4. aujourd'hui dans la fenêtre expedition.dateStart/dateEnd"""
    if (event_data.get('status') or '').lower() == 'live':
        return True

    now_paris = _paris_now()
    today_iso = now_paris.date().isoformat()  # 'YYYY-MM-DD'
    now_min = now_paris.hour * 60 + now_paris.minute

    # 1. rssSync (défini dans l'admin, carte « Rafraîchissement automatique »)
    rss_sync = event_data.get('rssSync') or {}
    ds = (rss_sync.get('dateStart') or '').strip()
    de = (rss_sync.get('dateEnd') or '').strip()
    if ds and de and ds <= today_iso <= de:
        hs = _hhmm_to_min((rss_sync.get('hourStart') or '00:00').strip())
        he = _hhmm_to_min((rss_sync.get('hourEnd') or '23:59').strip())
        if hs is not None and he is not None:
            if he >= hs:
                if hs <= now_min <= he:
                    return True
            else:
                # Plage traversant minuit
                if now_min >= hs or now_min <= he:
                    return True
        else:
            # Pas d'horaires valides → plage de dates seule suffit
            return True

    # 2. Phases
    for phase in (event_data.get('phases') or []):
        ds = (phase.get('dateStart') or '').strip()
        de = (phase.get('dateEnd') or '').strip()
        if ds and de and ds <= today_iso <= de:
            return True

    # 3. Expédition
    exp = event_data.get('expedition') or {}
    ds = (exp.get('dateStart') or '').strip()
    de = (exp.get('dateEnd') or '').strip()
    if ds and de and ds <= today_iso <= de:
        return True

    return False

# ── Traitement d'un événement ────────────────────────────────────────
# Emplacement de l'index des liens déjà importés (1 seul document par événement)
RSS_INDEX_PATH = ('_meta', 'rss_index')
# Nombre maximum de liens conservés dans l'index (garde-fou taille doc Firestore ~1 Mo)
RSS_INDEX_MAX = 8000


def _load_rss_index(event_ref):
    """Lit l'index des liens déjà importés en UNE seule lecture Firestore.
    Retourne (set_des_liens, liste_ordonnée, doc_ref, rebuilt).
    Rétro-compatible : si l'index n'existe pas encore, il est reconstruit une
    seule fois depuis la collection articles, puis réutilisé aux runs suivants."""
    idx_ref = event_ref.collection(RSS_INDEX_PATH[0]).document(RSS_INDEX_PATH[1])
    snap = idx_ref.get()  # 1 lecture
    if snap.exists:
        data = snap.to_dict() or {}
        links = data.get('links', []) or []
        return set(links), list(links), idx_ref, False

    # Première fois : reconstruire depuis les articles existants (coûteux, mais une seule fois)
    log.info("   ⚙ Index RSS absent — reconstruction unique depuis la collection articles")
    links = []
    seen = set()
    for doc in event_ref.collection('articles').stream():
        d = doc.to_dict() or {}
        link = d.get('link', '')
        if link and link != '#' and link not in seen:
            seen.add(link)
            links.append(link)
    return seen, links, idx_ref, True


def _save_rss_index(idx_ref, links_list):
    """Écrit l'index mis à jour en UNE seule écriture (tronque aux plus récents)."""
    if len(links_list) > RSS_INDEX_MAX:
        links_list = links_list[-RSS_INDEX_MAX:]
    idx_ref.set({
        'links': links_list,
        'count': len(links_list),
        'updated_at': firestore.SERVER_TIMESTAMP
    })


def process_event(db, event_ref, event_data):
    event_id = event_ref.id
    event_title = event_data.get('title', event_id)
    rss_feeds = event_data.get('rssFeeds', [])

    if not rss_feeds:
        return 0

    log.info(f"📡 Événement « {event_title} » — {len(rss_feeds)} flux RSS")

    articles_ref = event_ref.collection('articles')

    # ── Dédoublonnage via index léger (1 lecture au lieu de N) ──
    existing_links, links_list, idx_ref, rebuilt = _load_rss_index(event_ref)
    log.info(f"   {len(existing_links)} liens connus dans l'index")

    # Les mises à jour "brandnews" sur un article DÉJÀ importé nécessitent sa référence.
    # On ne la résout QUE si un flux _brandnews est présent (sinon zéro lecture supplémentaire).
    has_brandnews = any(f.get('label') == '_brandnews' for f in rss_feeds)
    docs_by_link = {}
    if has_brandnews:
        # Ciblé : on ne lit que les articles des flux brandnews concernés, pas toute la collection.
        bn_urls = [f.get('url', '') for f in rss_feeds if f.get('label') == '_brandnews' and f.get('url')]
        for bn_url in bn_urls:
            try:
                q = articles_ref.where('rss_feed', '==', bn_url).stream()
                for doc in q:
                    d = doc.to_dict() or {}
                    lk = d.get('link', '')
                    if lk:
                        docs_by_link[lk] = doc.reference
            except Exception as qe:
                log.warning(f"   ⚠ Lecture ciblée brandnews impossible : {qe}")

    total_imported = 0
    index_changed = rebuilt  # si reconstruit, on sauvegarde même sans nouveauté

    for feed_conf in rss_feeds:
        feed_url = feed_conf.get('url', '')
        feed_label = feed_conf.get('label', '')
        if not feed_url:
            continue

        log.info(f"   → Parsing {feed_label or feed_url}")

        try:
            feed = feedparser.parse(feed_url)
            if feed.bozo and not feed.entries:
                log.warning(f"     ⚠ Feed invalide ou vide : {feed.bozo_exception}")
                continue

            new_count = 0
            consecutive_known = 0
            for entry in feed.entries:
                link = getattr(entry, 'link', '') or ''
                title = getattr(entry, 'title', '') or ''

                if not title or not link:
                    continue

                if link in existing_links:
                    # Article déjà connu
                    if feed_label == '_brandnews' and link in docs_by_link:
                        try:
                            docs_by_link[link].update({'brandnews_feed': feed_url})
                            log.info(f"     ↻ Article existant marqué brandnews : {title[:60]}")
                        except Exception as ue:
                            log.warning(f"     ⚠ Impossible de marquer brandnews : {ue}")
                    # Arrêt anticipé : les flux sont triés du plus récent au plus ancien.
                    # Après plusieurs articles connus d'affilée, inutile de continuer.
                    # (désactivé pour un flux brandnews : on veut marquer tous les existants)
                    if feed_label != '_brandnews':
                        consecutive_known += 1
                        if consecutive_known >= 5:
                            break
                    continue

                consecutive_known = 0

                image = extract_image(entry)
                if not image and link:
                    image = fetch_og_image(link)

                # Date de publication parsée (datetime UTC) → Firestore la stocke en Timestamp.
                # C'est elle qui pilote le tri côté admin/front (champ `created_at`).
                # Si non parsable (pub_dt == None), on omet le champ : le tri utilisera
                # la date texte FR, plus fiable que l'heure d'import.
                pub_dt = get_published_datetime(entry)

                article = {
                    'title': title.strip(),
                    'link': link.strip(),
                    'author': extract_author(entry, feed_label),
                    'image': image,
                    'date': format_date(entry),
                    'source': 'rss',
                    'rss_feed': feed_url,
                    'imported_at': firestore.SERVER_TIMESTAMP
                }
                if pub_dt is not None:
                    article['created_at'] = pub_dt   # tri chronologique fiable
                if feed_label == '_brandnews':
                    article['brandnews_feed'] = feed_url

                articles_ref.add(article)
                existing_links.add(link)
                links_list.append(link)
                index_changed = True
                new_count += 1
                total_imported += 1

            log.info(f"     ✓ {new_count} nouveaux articles (sur {len(feed.entries)} dans le flux)")

        except Exception as e:
            log.error(f"     ✗ Erreur sur {feed_url}: {e}")

    # Sauvegarde de l'index (1 écriture) uniquement si nécessaire
    if index_changed:
        try:
            _save_rss_index(idx_ref, links_list)
        except Exception as se:
            log.warning(f"   ⚠ Sauvegarde index impossible : {se}")

    # Trace de la dernière sync (affichée dans l'admin) — 1 écriture
    try:
        event_ref.collection('_meta').document('last_sync').set({
            'timestamp': firestore.SERVER_TIMESTAMP,
            'source':    'github',
            'imported':  total_imported
        })
    except Exception as e:
        log.warning(f"   ⚠ Impossible d'écrire last_sync : {e}")

    return total_imported


# ── Un run complet : parcourt tous les events, retourne (imported, nb_events, any_live) ──
def run_once(db):
    events = db.collection('events').stream()
    total = 0
    event_count = 0
    any_live = False

    for doc in events:
        data = doc.to_dict()
        status = data.get('status', '')

        # Ignorer les événements terminés
        if status == 'ended':
            continue

        # Ignorer les événements sans flux RSS
        if not data.get('rssFeeds'):
            continue

        # Marque le mode burst si cet événement est en cours
        if event_is_live_now(data):
            any_live = True
            log.info(f"   🔴 Événement en cours détecté : {data.get('title', doc.id)}")

        event_count += 1
        imported = process_event(db, doc.reference, data)
        total += imported

    return total, event_count, any_live


# ── Backfill created_at (one-shot, pour articles RSS existants sans created_at) ──
def backfill_created_at(db):
    """Ajoute un `created_at` aux articles RSS importés AVANT ce correctif.
    On parse d'abord le champ `date` (format FR). Si échec, on retombe sur `imported_at`.
    S'exécute uniquement si la variable d'env BACKFILL_CREATED_AT=1."""
    log.info("🔧 Backfill created_at — démarrage")
    import re
    months_fr = {'janv': 1, 'févr': 2, 'fevr': 2, 'mars': 3, 'avr': 4, 'mai': 5,
                 'juin': 6, 'juil': 7, 'août': 8, 'aout': 8, 'sept': 9,
                 'oct': 10, 'nov': 11, 'déc': 12, 'dec': 12}

    def parse_fr_date(s):
        if not s:
            return None
        m = re.match(r'(\d{1,2})\s+([A-Za-zéûà.]+)\.?\s+(\d{4})', s.strip().lower())
        if not m:
            return None
        key = m.group(2).rstrip('.')
        mo = months_fr.get(key)
        if not mo:
            return None
        try:
            return datetime(int(m.group(3)), mo, int(m.group(1)), 12, 0, 0, tzinfo=timezone.utc)
        except Exception:
            return None

    total_patched = 0
    for ev_doc in db.collection('events').stream():
        patched = 0
        for art_doc in ev_doc.reference.collection('articles').stream():
            d = art_doc.to_dict() or {}
            if d.get('created_at'):
                continue  # déjà présent
            dt = parse_fr_date(d.get('date', '')) or d.get('imported_at')
            if not dt:
                continue
            try:
                art_doc.reference.update({'created_at': dt})
                patched += 1
            except Exception as e:
                log.warning(f"   ⚠ backfill échoué sur {art_doc.id}: {e}")
        if patched:
            log.info(f"   ✓ {ev_doc.id} : {patched} article(s) complétés")
            total_patched += patched
    log.info(f"🔧 Backfill terminé — {total_patched} article(s) mis à jour")


# ── Ajustement automatique de la cadence cron-job.org ──
def _adjust_cronjob_cadence(db):
    """Agrège la cadence souhaitée pour TOUS les events actifs (prend la minimale)
    et met à jour cron-job.org via son API si elle diffère de la cadence actuelle.
    Appelle les 2 secrets : CRONJOB_API_KEY et CRONJOB_JOB_ID. Silencieux si absents."""
    api_key = os.environ.get('CRONJOB_API_KEY')
    job_id  = os.environ.get('CRONJOB_JOB_ID')
    if not api_key or not job_id:
        return  # non configuré

    # Calcule la cadence minimale souhaitée sur tous les events actifs
    min_cadence = None
    for ev_doc in db.collection('events').stream():
        data = ev_doc.to_dict() or {}
        if (data.get('status') or '').lower() == 'ended':
            continue
        rss_sync = data.get('rssSync') or {}
        live = event_is_live_now(data)
        c_live = int(rss_sync.get('cronIntervalLive') or 15)
        c_off  = int(rss_sync.get('cronIntervalOffline') or 360)
        cadence = c_live if live else c_off
        if cadence and (min_cadence is None or cadence < min_cadence):
            min_cadence = cadence

    if not min_cadence or min_cadence < 1:
        return

    try:
        # Récupère la cadence actuellement configurée
        headers = {
            'Authorization': 'Bearer ' + api_key,
            'Content-Type':  'application/json'
        }
        r = requests.get(f'{CRONJOB_API_BASE}/jobs/{job_id}', headers=headers, timeout=10)
        if not r.ok:
            log.warning(f"   ⚠ cron-job.org GET job échec HTTP {r.status_code}")
            return
        job = r.json().get('jobDetails') or r.json().get('job') or r.json()
        sched = (job or {}).get('schedule') or {}
        current_mins = sorted([m for m in (sched.get('minutes') or []) if m >= 0])
        current_cadence = None
        if len(current_mins) == 1:
            # 1 valeur + hours=[-1] → "toutes les 60 min"
            if (sched.get('hours') or [-1]) == [-1]:
                current_cadence = 60
        elif len(current_mins) >= 2:
            current_cadence = current_mins[1] - current_mins[0]

        if current_cadence == min_cadence:
            return  # Rien à faire

        # Construit la nouvelle schedule
        if min_cadence >= 60:
            mins = [0]
            # Pour > 60 min, on garde hours=[-1] et on exécute la 1re minute de chaque Nth heure
            # cron-job.org ne supporte pas directement "toutes les N heures" si N > 1 et N < 24
            # → on fallback sur minutes=[0] + hours=[-1] = toutes les heures pour N=60
            # → pour >60, on choisit un intervalle d'heures qui divise 24
            if min_cadence > 60:
                h_step = max(1, int(round(min_cadence / 60)))
                hours = [h for h in range(0, 24, h_step)]
            else:
                hours = [-1]
        else:
            mins = list(range(0, 60, min_cadence))
            hours = [-1]

        new_schedule = {
            'timezone': 'Europe/Paris',
            'hours':    hours,
            'mdays':    [-1],
            'minutes':  mins,
            'months':   [-1],
            'wdays':    [-1]
        }
        patch = {'job': {'schedule': new_schedule}}
        r2 = requests.patch(f'{CRONJOB_API_BASE}/jobs/{job_id}', headers=headers, json=patch, timeout=10)
        if r2.ok:
            log.info(f"   ⏰ Cadence cron-job.org ajustée : {current_cadence} → {min_cadence} min")
        else:
            log.warning(f"   ⚠ cron-job.org PATCH échec HTTP {r2.status_code}: {r2.text[:200]}")
    except Exception as e:
        log.warning(f"   ⚠ Ajustement cron-job.org impossible : {e}")


# ── Main ─────────────────────────────────────────────────────────────
def main():
    log.info("═══ sync_rss.py — Import RSS TourMaG Live ═══")
    db = init_firebase()

    # Backfill ponctuel si demandé via secret GitHub Actions
    if os.environ.get("BACKFILL_CREATED_AT") == "1":
        backfill_created_at(db)

    # Paramètres du mode burst (surchargables par variables d'env).
    # Calé pour tenir dans le timeout GitHub Actions de 5 min (avec marge pour
    # le setup Python + install deps au début du run).
    BURST_MAX_SECONDS = int(os.environ.get("BURST_MAX_SECONDS", "240"))  # 4 min max
    BURST_INTERVAL    = int(os.environ.get("BURST_INTERVAL", "60"))     # 1 min entre syncs

    # Premier run
    log.info("▶ Run initial")
    total, event_count, any_live = run_once(db)
    burst_runs = 0

    # Mode burst : au moins un événement en cours → on boucle pendant max 12 min
    if any_live and BURST_MAX_SECONDS > 0 and BURST_INTERVAL > 0:
        log.info(f"🔥 Mode burst activé — refresh toutes les {BURST_INTERVAL}s pendant max {BURST_MAX_SECONDS}s")
        deadline = time.monotonic() + BURST_MAX_SECONDS
        while time.monotonic() + BURST_INTERVAL < deadline:
            time.sleep(BURST_INTERVAL)
            burst_runs += 1
            log.info(f"🔄 Burst run #{burst_runs}")
            t, _, still_live = run_once(db)
            total += t
            if not still_live:
                log.info("   Plus aucun événement en cours — fin du burst")
                break
        log.info(f"🔥 Burst terminé — {burst_runs} run(s) supplémentaire(s)")
    elif any_live:
        log.info("   (burst désactivé par config)")
    else:
        log.info("   Aucun événement en cours — exit immédiat (cadence normale 15 min)")

    # Ajustement automatique de la cadence cron-job.org (si configuré)
    try:
        _adjust_cronjob_cadence(db)
    except Exception as e:
        log.warning(f"   ⚠ _adjust_cronjob_cadence a planté : {e}")

    log.info(f"═══ Terminé — {total} articles importés sur {event_count} événement(s), {burst_runs} burst run(s) ═══")

    # Écrire un summary pour GitHub Actions
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        with open(summary_file, "a") as f:
            mode = f"🔥 Burst ({burst_runs} runs supplémentaires)" if burst_runs else "Normal (1 run)"
            f.write(f"## 📡 Sync RSS\n")
            f.write(f"- Mode : **{mode}**\n")
            f.write(f"- **{event_count}** événement(s) traité(s)\n")
            f.write(f"- **{total}** article(s) importé(s) au total\n")
            f.write(f"- Exécuté le {datetime.now(timezone.utc).strftime('%d/%m/%Y à %H:%M UTC')}\n")

if __name__ == '__main__':
    main()
