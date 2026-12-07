#!/usr/bin/env python3
"""Rust Tracker на Python. Только стандартная библиотека, нужен Python 3.9+.
Два режима:
  локальный  (PUBLIC_URL пуст): один пользователь, без входа, как раньше;
  публичный  (PUBLIC_URL задан): вход через Steam, у каждого свой список слежки и свой Telegram."""
import atexit, base64, hmac, ipaddress, json, os, re, secrets, socket, sys, threading, time, uuid
import urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http import cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import rustplus_bridge
import rustplus_hub
try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

HERE = os.path.dirname(os.path.abspath(__file__))


def load_env():
    try:
        with open(os.path.join(HERE, '.env'), encoding='utf-8-sig') as f:
            for line in f:
                m = re.match(r'^\s*([A-Z_]+)\s*=\s*(.*?)\s*$', line)
                if not m or m.group(1) in os.environ:
                    continue
                v = re.sub(r'\s+#.*$', '', m.group(2))      # комментарий в конце строки
                v = re.sub(r'^["\']|["\']$', '', v.strip())
                os.environ[m.group(1)] = v
    except OSError:
        pass


load_env()
E = os.environ


def num(name, default, minimum):
    try:
        return max(minimum, int(E.get(name) or default))
    except ValueError:
        return default


KEY = E.get('STEAM_API_KEY', '')
PORT = num('PORT', 3000, 1)
HOST = E.get('HOST') or '127.0.0.1'
PUBLIC_URL = (E.get('PUBLIC_URL') or '').rstrip('/')
MULTI = bool(PUBLIC_URL)
TG_TOKEN, TG_CHAT = E.get('TG_BOT_TOKEN', ''), E.get('TG_CHAT_ID', '')
POLL_SEC = num('POLL_SEC', 60, 20)
BAN_MIN = num('BAN_CHECK_MIN', 30, 5)
MAX_WATCH = num('MAX_WATCH', 30, 1) if MULTI else 300
LOOKUPS_PER_DAY = num('LOOKUPS_PER_DAY', 300, 10)
BM_TOKEN = E.get('BM_TOKEN', '')                      # необязательно: ключ BattleMetrics, повышает лимиты
SERVER_POLL_MIN = num('SERVER_POLL_MIN', 10, 5)       # как часто обновлять серверы из BattleMetrics
MAX_MY_SERVERS = num('MAX_MY_SERVERS', 20, 1) if MULTI else 100
MAX_SERVERS = num('MAX_SERVERS', 200, 10)             # всего серверов на сайте
RP_POLL = num('RUSTPLUS_POLL_SEC', 20, 10)            # как часто опрашивать устройства Rust+ (секунды)
RP_FCM_FILE = E.get('RUSTPLUS_FCM_FILE', '')          # файл с данными FCM для сопряжения кнопкой Pair в игре
RP_PREFIX = E.get('RUSTPLUS_PREFIX', '!')              # с чего начинаются команды бота в командном чате игры
RP_KEY = E.get('RUSTPLUS_KEY', '').strip()              # секретный ключ шифрования: включает Rust+ на публичном сайте для всех
RP_MAX_USERS = num('RUSTPLUS_MAX_USERS', 20, 1)       # сколько пользователей одновременно могут пользоваться Rust+
RP_USER_SERVERS = num('RUSTPLUS_USER_SERVERS', 3, 1)  # серверов Rust+ на пользователя
RP_USER_DEVICES = num('RUSTPLUS_USER_DEVICES', 30, 1) # устройств Rust+ на пользователя
HUB = None                                            # менеджер мостов Rust+ для всех пользователей (публичный режим)
RP_OWNER = E.get('RUSTPLUS_OWNER', '').strip()         # SteamID64 владельца: включает Rust+ на публичном сайте только для него
if RP_OWNER and not re.fullmatch(r'\d{17}', RP_OWNER):
    print('RUSTPLUS_OWNER должен быть SteamID64 из 17 цифр, Rust+ на публичном сайте выключен')
    RP_OWNER = ''
RP = None                                             # мост к Rust+, создаётся в main() только в локальном режиме
ADMINS = {x for x in re.split(r'[\s,]+', E.get('ADMIN_STEAMIDS', '')) if x}
TZ = E.get('TZ_NAME') or 'Europe/Warsaw'
RUST = '252490'
BASE = 76561197960265728
BOT_USERNAME = None
APP_VERSION = '2026.12.04-rustplus'   # показывается внизу слева на сайте: по ней видно, что загружена новая версия
LOCAL_USER = {'sid': 'local', 'name': 'Локальный режим', 'avatar': ''}
try:
    TZI = ZoneInfo(TZ) if ZoneInfo else None
except Exception:
    TZI = None  # на Windows без tzdata: берём часовой пояс системы

now = lambda: int(time.time())
is_id = lambda s: bool(re.fullmatch(r'\d{17}', s or ''))
hesc = lambda s: str('' if s is None else s).replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')
plink = lambda i: 'https://steamcommunity.com/profiles/' + i


def clean(s, n):
    return re.sub(r'[\x00-\x1f]', ' ', str('' if s is None else s)).strip()[:n]


def rnd(x):  # округление как в JS, а не «банковское»
    return int(x + 0.5)


# ---------------- хранилище (JSON-файл) ----------------
# players: общие данные об отслеживаемых аккаунтах (история одна на всех)
# watch:   watch[кто_следит][за_кем] = теги, заметка, группа, флаг оповещения
# users, sessions, optout: вход, сессии и отказавшиеся от слежки
DB_FILE = os.path.join(HERE, 'data', 'db.json')
db = {'players': {}, 'names': {}, 'watch': {}, 'users': {}, 'sessions': {}, 'optout': [],
      'servers': {}, 'myservers': {}, 'claims': {}, 'rustplus': {'servers': {}, 'devices': {}}}
lock = threading.RLock()
dirty = False
try:
    with open(DB_FILE, encoding='utf-8') as f:
        db.update(json.load(f))
except (OSError, ValueError):
    pass


def migrate():  # старый формат (теги внутри игрока) -> новый
    for k in ('servers', 'myservers', 'claims'):
        db.setdefault(k, {})
    for tid, rec in db['players'].items():
        if 'tags' in rec:
            db['watch'].setdefault('local', {})[tid] = {
                'tags': rec.pop('tags'), 'note': rec.pop('note', ''), 'group': rec.pop('group', ''),
                'alertRust': rec.pop('alertRust', False), 'added': rec.get('added', int(time.time()))}
    t = int(time.time())
    db['sessions'] = {k: v for k, v in db['sessions'].items() if v['exp'] > t}


migrate()


def save():
    global dirty
    dirty = True


def flush():
    global dirty
    with lock:
        if not dirty:
            return
        dirty = False
        os.makedirs(os.path.dirname(DB_FILE), exist_ok=True)
        with open(DB_FILE + '.tmp', 'w', encoding='utf-8') as f:
            json.dump(db, f, ensure_ascii=False)
        os.replace(DB_FILE + '.tmp', DB_FILE)


atexit.register(flush)

# ---------------- Steam API ----------------


class SteamError(Exception):
    def __init__(self, status):
        super().__init__('Steam API %s' % status)
        self.status = status


cache = {}


def fetch(url, data=None, headers=None, timeout=15):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read(), r.headers


def steam(path, params, ttl=30):
    q = dict(params)
    q['key'] = KEY
    url = 'https://api.steampowered.com/' + path + '?' + urllib.parse.urlencode(q)
    hit = cache.get(url)
    if hit and hit[0] > time.time():
        return hit[1]
    try:
        body, _ = fetch(url)
    except urllib.error.HTTPError as e:
        raise SteamError(e.code)
    v = json.loads(body.decode('utf-8'))
    if ttl > 0:
        cache[url] = (time.time() + ttl, v)
    if len(cache) > 2000:
        cache.clear()
    return v


def safe(fn, *a, **k):
    try:
        return fn(*a, **k)
    except Exception:
        return None


def dig(d, *keys):
    for k in keys:
        if d is None:
            return None
        try:
            d = d[k]
        except (KeyError, IndexError, TypeError):
            return None
    return d


def resolve(q):
    q = (q or '').strip()
    if is_id(q):
        return q
    m = re.fullmatch(r'STEAM_[0-5]:([01]):(\d+)', q, re.I)
    if m:
        return str(BASE + int(m.group(2)) * 2 + int(m.group(1)))
    m = re.fullmatch(r'\[U:1:(\d+)\]', q, re.I)
    if m:
        return str(BASE + int(m.group(1)))
    m = re.search(r'steamcommunity\.com/profiles/(\d{17})', q)
    if m:
        return m.group(1)
    m = re.search(r'steamcommunity\.com/id/([^/?#\s]+)', q)
    if m:
        q = m.group(1)
    if not re.fullmatch(r'[\w-]{2,32}', q):
        return None
    d = steam('ISteamUser/ResolveVanityURL/v1/', {'vanityurl': q}, 300)
    return d['response']['steamid'] if d['response'].get('success') == 1 else None


pool = ThreadPoolExecutor(max_workers=12)


def player(sid):
    jobs = {
        'sum': (steam, 'ISteamUser/GetPlayerSummaries/v2/', {'steamids': sid}, 30),
        'bans': (steam, 'ISteamUser/GetPlayerBans/v1/', {'steamids': sid}, 300),
        'owned': (steam, 'IPlayerService/GetOwnedGames/v1/', {'input_json': json.dumps(
            {'steamid': sid, 'include_played_free_games': True, 'appids_filter': [int(RUST)]})}, 120),
        'recent': (steam, 'IPlayerService/GetRecentlyPlayedGames/v1/', {'steamid': sid, 'count': 6}, 120),
        'level': (steam, 'IPlayerService/GetSteamLevel/v1/', {'steamid': sid}, 300),
        'friends': (steam, 'ISteamUser/GetFriendList/v1/', {'steamid': sid, 'relationship': 'friend'}, 300),
        'stats': (steam, 'ISteamUserStats/GetUserStatsForGame/v2/', {'steamid': sid, 'appid': RUST}, 120),
    }
    futs = {k: pool.submit(safe, *v) for k, v in jobs.items()}
    r = {k: f.result() for k, f in futs.items()}
    p = dig(r['sum'], 'response', 'players', 0)
    if not p:
        return None
    game = dig(r['owned'], 'response', 'games', 0)
    st = {s['name']: s['value'] for s in (dig(r['stats'], 'playerstats', 'stats') or [])}
    kills = st.get('kill_player')
    deaths = st['deaths'] if st.get('deaths') is not None else st.get('death_player')
    ach_list = dig(r['stats'], 'playerstats', 'achievements')
    ach = len([a for a in ach_list if a.get('achieved')]) if ach_list is not None else None
    lvl = dig(r['level'], 'response', 'player_level')
    fired = st.get('bullet_fired')
    return {
        'profile': p,
        'isPublic': p.get('communityvisibilitystate') == 3,
        'bans': dig(r['bans'], 'players', 0),
        'rust': {
            'owned': bool(game),
            'minutesTotal': game.get('playtime_forever') if game else None,
            'minutes2w': game.get('playtime_2weeks') if game else None,
            'lastPlayed': game.get('rtime_last_played') if game else None,
            'statsVisible': len(st) > 0,
        },
        'm': {
            'hours': rnd(game['playtime_forever'] / 60) if game else None,
            'hours2w': rnd(game['playtime_2weeks'] / 60) if game and game.get('playtime_2weeks') is not None else None,
            'kills': kills, 'deaths': deaths,
            'kd': round(kills / deaths, 2) if kills is not None and deaths else None,
            'acc': round((st.get('bullet_hit_player') or 0) / fired * 100, 1) if fired else None,
            'hs': st.get('headshot'), 'fired': fired,
            'wood': st.get('harvest.wood'), 'stone': st.get('harvest.stones'),
            'ach': ach, 'level': lvl,
        },
        'stats': st,
        'recent': dig(r['recent'], 'response', 'games') or [],
        'level': lvl,
        'friends': len(dig(r['friends'], 'friendslist', 'friends')) if dig(r['friends'], 'friendslist', 'friends') is not None else None,
    }


def status(ids, ttl=20):
    d = steam('ISteamUser/GetPlayerSummaries/v2/', {'steamids': ','.join(ids)}, ttl)
    return [{
        'steamid': p['steamid'], 'name': p.get('personaname'), 'avatar': p.get('avatarfull'),
        'state': p.get('personastate', 0), 'gameid': p.get('gameid') or None,
        'game': p.get('gameextrainfo') or None, 'server': p.get('gameserverip') or None,
        'lastlogoff': p.get('lastlogoff') or None,
    } for p in d['response'].get('players', [])]


# ---------------- BattleMetrics: адрес сервера -> название ----------------
bm = {}


def server_name(addr):
    if not addr or not re.fullmatch(r'[\d.]+:\d+', addr):
        return None
    c = bm.get(addr)
    if c and c[0] > time.time():
        return c[1]
    v = None
    try:
        ip, port = addr.split(':')
        q = urllib.parse.urlencode({'filter[game]': 'rust', 'filter[search]': ip, 'page[size]': 25})
        body, _ = fetch('https://api.battlemetrics.com/servers?' + q, headers={'User-Agent': 'rust-tracker'})
        lst = json.loads(body).get('data', [])
        pn = int(port)
        s = next((x for x in lst if x['attributes']['port'] == pn), None) or \
            next((x for x in lst if x['attributes']['port'] + 1 == pn or x['attributes']['port'] == pn + 1), None)
        if s:
            a = s['attributes']
            v = {'name': a['name'], 'players': a.get('players'), 'max': a.get('maxPlayers'), 'id': s['id']}
    except Exception:
        pass
    bm[addr] = (time.time() + (600 if v else 120), v)
    return v


# ---------------- Telegram ----------------
def tg_api(method, payload, timeout=15):
    try:
        body, _ = fetch('https://api.telegram.org/bot%s/%s' % (TG_TOKEN, method), data=json.dumps(payload).encode(),
                        headers={'Content-Type': 'application/json'}, timeout=timeout)
        return json.loads(body)
    except Exception:
        return None


def tg(chat, text):
    if not (TG_TOKEN and chat):
        return False
    r = tg_api('sendMessage', {'chat_id': chat, 'text': text, 'parse_mode': 'HTML', 'disable_web_page_preview': True})
    return bool(r and r.get('ok'))


def tg_photo(chat, png, caption):
    if not (TG_TOKEN and chat):
        return False
    b = uuid.uuid4().hex
    parts = []
    for k, v in (('chat_id', chat), ('caption', caption), ('parse_mode', 'HTML')):
        parts.append(('--%s\r\nContent-Disposition: form-data; name="%s"\r\n\r\n%s\r\n' % (b, k, v)).encode())
    parts.append(('--%s\r\nContent-Disposition: form-data; name="photo"; filename="card.png"\r\n'
                  'Content-Type: image/png\r\n\r\n' % b).encode() + png + b'\r\n')
    parts.append(('--%s--\r\n' % b).encode())
    try:
        fetch('https://api.telegram.org/bot%s/sendPhoto' % TG_TOKEN, data=b''.join(parts),
              headers={'Content-Type': 'multipart/form-data; boundary=' + b}, timeout=30)
        return True
    except Exception:
        return False


def chat_of(sid):
    """Куда слать сообщения этому пользователю."""
    if not TG_TOKEN:
        return None
    if not MULTI:
        return TG_CHAT or None
    return dig(db['users'].get(sid), 'tg', 'chat')


def user_chat(user):
    with lock:
        return chat_of(user['sid'])


def watchers(tid):
    with lock:
        return [(sid, w[tid]) for sid, w in db['watch'].items() if tid in w]


def drop_orphans():
    used = set()
    for w in db['watch'].values():
        used.update(w)
    for tid in [t for t in db['players'] if t not in used]:
        del db['players'][tid]


def handle_update(u):
    """Входящее сообщение боту: привязка чата по коду с сайта, /stop, /status."""
    m = u.get('message') or {}
    chat, text = dig(m, 'chat', 'id'), (m.get('text') or '').strip()
    if not chat or dig(m, 'chat', 'type') != 'private':
        return
    if text.startswith('/start'):
        code = text[6:].strip()
        if not code:
            tg(chat, 'Привет! Чтобы получать оповещения, откройте сайт, зайдите в «Настройки» и нажмите «Подключить Telegram».')
            return
        with lock:
            user = next((x for x in db['users'].values() if x.get('link_code') == code and x.get('link_exp', 0) > now()), None)
            if user:
                for x in db['users'].values():
                    if dig(x, 'tg', 'chat') == chat:
                        x.pop('tg', None)
                user['tg'] = {'chat': chat, 't': now()}
                user.pop('link_code', None)
                user.pop('link_exp', None)
                save()
        tg(chat, '✅ Готово, %s. Сюда будут приходить новые баны игроков из вашей слежки и вход в Rust, если вы включили это у игрока.\n/status — кто сейчас онлайн, /stop — отключить.' % hesc(user['name'])
           if user else 'Ссылка устарела. Нажмите «Подключить Telegram» на сайте ещё раз.')
    elif text.startswith('/stop'):
        with lock:
            for x in db['users'].values():
                if dig(x, 'tg', 'chat') == chat:
                    x.pop('tg', None)
            save()
        tg(chat, 'Оповещения отключены. Подключить снова можно на сайте.')
    elif text.startswith('/status'):
        with lock:
            user = next((x for x in db['users'].values() if dig(x, 'tg', 'chat') == chat), None)
            lines = []
            if user:
                for tid in db['watch'].get(user['sid'], {}):
                    r = db['players'].get(tid)
                    l = (r or {}).get('last') or {}
                    if l.get('gameid') == RUST:
                        lines.append('🟠 %s в Rust' % hesc(r['name']))
                    elif l.get('state', 0) > 0 or l.get('gameid'):
                        lines.append('🟢 %s в сети' % hesc(r['name']))
        tg(chat, '\n'.join(lines) if lines else ('Сейчас никого из слежки нет в сети.' if user else 'Чат не привязан к аккаунту. Подключите Telegram на сайте.'))


def bot_loop():
    global BOT_USERNAME
    BOT_USERNAME = dig(tg_api('getMe', {}), 'result', 'username')
    off = 0
    while True:
        try:
            r = tg_api('getUpdates', {'offset': off, 'timeout': 25, 'allowed_updates': ['message']}, timeout=35)
            if r is None:
                time.sleep(5)
                continue
            for u in r.get('result', []):
                off = u['update_id'] + 1
                try:
                    handle_update(u)
                except Exception as e:
                    print('bot:', e, file=sys.stderr)
        except Exception:
            time.sleep(5)


# ---------------- история, ники, баны ----------------
def slot(ts):
    d = datetime.fromtimestamp(ts, TZI) if TZI else datetime.fromtimestamp(ts)
    return d.weekday() * 24 + d.hour  # Пн = 0


def record_name(sid, name):
    if not name:
        return
    with lock:
        a = db['names'].setdefault(sid, [])
        if not a or a[-1]['name'] != name:
            a.append({'name': name, 't': now()})
            del a[:-50]
            save()


def ev(rec, typ, **extra):
    rec['events'].append(dict(t=now(), type=typ, **extra))
    del rec['events'][:-300]
    save()


def W(user):  # список слежки конкретного пользователя
    return db['watch'].setdefault(user['sid'], {})


def pub(user, tid):
    r, m = db['players'][tid], W(user).get(tid, {})
    return {'id': tid, 'name': r['name'], 'avatar': r['avatar'], 'last': r.get('last'), 'bans': r.get('bans'),
            'added': m.get('added'), 'tags': m.get('tags', []), 'note': m.get('note', ''),
            'group': m.get('group', ''), 'alertRust': m.get('alertRust', False)}


def notify(alerts):
    for kind, tid, name, a, b, c in alerts:
        if kind == 'rust':
            sn = server_name(a)
            text = '🎮 <b>%s</b> зашёл в Rust' % hesc(name) + \
                   ('\nСервер: ' + hesc(sn['name']) if sn else '\nСервер: ' + hesc(a) if a else '') + '\n' + plink(tid)
        else:
            text = '🚨 <b>%s</b>: новый бан\nVAC: %s, игровых: %s%s\n%s' % (
                hesc(name), a, b, ', бан сообщества' if c else '', plink(tid))
        for sid, meta in watchers(tid):
            if kind == 'rust' and not meta.get('alertRust'):
                continue
            chat = chat_of(sid)
            if chat:
                tg(chat, text)
                time.sleep(0.05)


poll_lock = threading.Lock()


def poll():
    if not poll_lock.acquire(blocking=False):
        return
    try:
        with lock:
            ids = list(db['players'])
        alerts = []
        for i in range(0, len(ids), 100):
            lst = status(ids[i:i + 100], 0)
            t = now()
            for p in lst:
                with lock:
                    rec = db['players'].get(p['steamid'])
                    if not rec:
                        continue
                    rec['name'], rec['avatar'] = p['name'], p['avatar']
                    record_name(rec['id'], p['name'])
                    prev = rec.get('last')
                    was_on = prev and (prev['state'] > 0 or prev['gameid'])
                    is_on = p['state'] > 0 or p['gameid']
                    rust_now = p['gameid'] == RUST
                    if prev:
                        if not was_on and is_on:
                            ev(rec, 'online')
                        if was_on and not is_on:
                            ev(rec, 'offline')
                        if prev['gameid'] != RUST and rust_now:
                            ev(rec, 'rust_start', server=p['server'])
                            alerts.append(('rust', rec['id'], p['name'], p['server'], None, None))
                        elif prev['gameid'] == RUST and not rust_now:
                            ev(rec, 'rust_stop')
                        elif rust_now and prev.get('server') != p['server']:
                            ev(rec, 'server', server=p['server'])
                    rec['last'] = {'state': p['state'], 'gameid': p['gameid'], 'game': p['game'], 'server': p['server'], 't': t}
                    cell = rec['heat'][slot(t)]
                    cell[0] += 1
                    if is_on:
                        cell[1] += 1
                    if rust_now:
                        cell[2] += 1
            save()
        notify(alerts)
    except Exception as e:
        print('poll:', e, file=sys.stderr)
    finally:
        poll_lock.release()


def check_bans():
    try:
        with lock:
            ids = list(db['players'])
        alerts = []
        for i in range(0, len(ids), 100):
            d = steam('ISteamUser/GetPlayerBans/v1/', {'steamids': ','.join(ids[i:i + 100])}, 0)
            for b in d.get('players', []):
                with lock:
                    rec = db['players'].get(b['SteamId'])
                    if not rec:
                        continue
                    nb = {'vac': b['NumberOfVACBans'], 'game': b['NumberOfGameBans'], 'community': b['CommunityBanned'],
                          'econ': b['EconomyBan'], 'days': b['DaysSinceLastBan']}
                    o = rec.get('bans')
                    if o and (nb['vac'] > o['vac'] or nb['game'] > o['game'] or (nb['community'] and not o['community'])):
                        ev(rec, 'ban', vac=nb['vac'], game=nb['game'])
                        alerts.append(('ban', rec['id'], rec['name'], nb['vac'], nb['game'], nb['community']))
                    rec['bans'] = nb
            save()
        notify(alerts)
    except Exception as e:
        print('bans:', e, file=sys.stderr)


# ---------------- вход через Steam (OpenID 2.0) ----------------
def openid_login_url():
    p = {'openid.ns': 'http://specs.openid.net/auth/2.0', 'openid.mode': 'checkid_setup',
         'openid.return_to': PUBLIC_URL + '/auth/callback', 'openid.realm': PUBLIC_URL,
         'openid.identity': 'http://specs.openid.net/auth/2.0/identifier_select',
         'openid.claimed_id': 'http://specs.openid.net/auth/2.0/identifier_select'}
    return 'https://steamcommunity.com/openid/login?' + urllib.parse.urlencode(p)


def openid_verify(Q):
    """Возвращает SteamID64, если Steam подтвердил вход, иначе None."""
    if Q.get('openid.mode') != 'id_res' or Q.get('openid.return_to') != PUBLIC_URL + '/auth/callback':
        return None
    m = re.fullmatch(r'https://steamcommunity\.com/openid/id/(\d{17})', Q.get('openid.claimed_id', ''))
    if not m:
        return None
    chk = dict(Q)
    chk['openid.mode'] = 'check_authentication'
    try:
        body, _ = fetch('https://steamcommunity.com/openid/login', data=urllib.parse.urlencode(chk).encode(),
                        headers={'Content-Type': 'application/x-www-form-urlencoded'})
    except Exception:
        return None
    return m.group(1) if b'is_valid:true' in body else None


def login_user(sid):
    try:
        s = (status([sid], 0) or [{}])[0]
    except Exception:
        s = {}
    t = now()
    with lock:
        u = db['users'].setdefault(sid, {'sid': sid, 'created': t})
        u['name'] = s.get('name') or u.get('name') or 'Игрок ' + sid[-4:]
        u['avatar'] = s.get('avatar') or u.get('avatar', '')
        tok = secrets.token_urlsafe(32)
        db['sessions'] = {k: v for k, v in db['sessions'].items() if v['exp'] > t}
        db['sessions'][tok] = {'sid': sid, 'exp': t + 30 * 86400}
        save()
    return tok


# ---------------- вайпы: общий и по серверам ----------------
def first_thursday_ts(y, m):
    """Принудительный вайп Rust: первый четверг месяца, 14:00 по востоку США (19:00 UTC зимой, 18:00 летом)."""
    d = 1
    while datetime(y, m, d).weekday() != 3:
        d += 1
    sun = 1
    while datetime(y, m, sun).weekday() != 6:
        sun += 1
    dst = 4 <= m <= 10 or (m == 11 and d < sun)   # в США летнее время до первого воскресенья ноября
    return int(datetime(y, m, d, 18 if dst else 19, tzinfo=timezone.utc).timestamp())


def prev_force_wipe_ts(before=None):
    before = now() if before is None else before
    d = datetime.fromtimestamp(before, timezone.utc)
    y, m = d.year, d.month
    for _ in range(3):
        ts = first_thursday_ts(y, m)
        if ts <= before:
            return ts
        y, m = (y - 1, 12) if m == 1 else (y, m - 1)


def force_wipe_ts(after=None):
    after = now() if after is None else after
    d = datetime.fromtimestamp(after, timezone.utc)
    y, m = d.year, d.month
    for _ in range(3):
        ts = first_thursday_ts(y, m)
        if ts > after:
            return ts
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def clean_schedule(x):
    x = x if isinstance(x, dict) else {}
    kind = x.get('kind') if x.get('kind') in ('force', 'weekly', 'biweekly') else 'force'
    if kind == 'force':
        return {'kind': 'force'}
    try:
        dow = max(0, min(6, int(x.get('dow', 3))))
    except (TypeError, ValueError):
        dow = 3
    t = str(x.get('time', '19:00'))
    return {'kind': kind, 'dow': dow, 'time': t if re.fullmatch(r'([01]\d|2[0-3]):[0-5]\d', t) else '19:00'}


def next_wipe(sv, t=None):
    """Ближайший вайп: расписание владельца или общий вайп, что раньше."""
    t = now() if t is None else t
    cand = [force_wipe_ts(t)]
    sc = sv.get('schedule') or {'kind': 'force'}
    if sc.get('kind') in ('weekly', 'biweekly'):
        hh, mm = map(int, sc['time'].split(':'))
        base = t
        if sc['kind'] == 'biweekly' and sv.get('last_wipe'):
            base = max(t, sv['last_wipe'] + 13 * 86400)
        d0 = datetime.fromtimestamp(base, timezone.utc).replace(hour=hh, minute=mm, second=0, microsecond=0)
        for i in range(9):
            c = d0 + timedelta(days=i)
            if c.weekday() == sc['dow'] and int(c.timestamp()) > base:
                cand.append(int(c.timestamp()))
                break
    return min(cand)


# --- BattleMetrics ---
bm_cache = {}


def bm_get(path, params=None):
    url = 'https://api.battlemetrics.com' + path + ('?' + urllib.parse.urlencode(params) if params else '')
    h = {'User-Agent': 'rust-tracker'}
    if BM_TOKEN:
        h['Authorization'] = 'Bearer ' + BM_TOKEN
    body, _ = fetch(url, headers=h)
    return json.loads(body)


def parse_iso(v):
    try:
        return int(datetime.fromisoformat(re.sub(r'\.\d+', '', str(v)).replace('Z', '+00:00')).timestamp())
    except (ValueError, TypeError):
        return None


def bm_parse(item):
    a, d = item.get('attributes') or {}, (item.get('attributes') or {}).get('details') or {}
    game = dig(item, 'relationships', 'game', 'data', 'id')
    if game and game != 'rust':
        return None
    return {'id': str(item['id']), 'name': clean(a.get('name'), 120), 'addr': '%s:%s' % (a.get('ip'), a.get('port')),
            'players': a.get('players'), 'max': a.get('maxPlayers'), 'status': a.get('status'),
            'country': clean(a.get('country'), 3), 'last_wipe': parse_iso(d.get('rust_last_wipe')),
            'modded': bool(d.get('rust_modded')), 'type': clean(d.get('rust_type'), 20),
            'size': d.get('rust_world_size'), 'desc': str(d.get('rust_description') or '')}


def bm_server(sid, fresh=False):
    c = bm_cache.get(sid)
    if c and c[0] > time.time() and not fresh:
        return c[1]
    p = bm_parse(bm_get('/servers/' + sid)['data'])
    if p:
        bm_cache[sid] = (time.time() + 300, p)
        if len(bm_cache) > 500:
            bm_cache.clear()
    return p


class FindError(Exception):
    """Понятное пользователю сообщение: почему сервер не найден."""


def is_public_ip(ip):
    try:
        return ipaddress.ip_address(ip).is_global
    except ValueError:
        return False


def parse_a2s(b):
    """Разбор ответа A2S_INFO (Valve Source Query)."""
    def cstr(i):
        j = b.index(b'\x00', i)
        return b[i:j].decode('utf-8', 'replace'), j + 1
    name, i = cstr(1)
    _, i = cstr(i)                       # карта
    folder, i = cstr(i)
    game, i = cstr(i)
    i += 2                               # app id
    players, maxp = b[i], b[i + 1]
    i += 3                               # игроки, максимум, боты
    i += 4                               # тип, ОС, пароль, VAC
    _, i = cstr(i)                       # версия
    edf = b[i]
    i += 1
    kw = ''
    if edf & 0x80:
        i += 2
    if edf & 0x10:
        i += 8
    if edf & 0x40:
        i += 2
        _, i = cstr(i)
    if edf & 0x20:
        kw, _ = cstr(i)
    return {'name': clean(name, 120), 'folder': folder, 'game': game, 'players': players, 'max': maxp, 'kw': kw}


def a2s_info(ip, port, timeout=2.0):
    req = b'\xff\xff\xff\xffTSource Engine Query\x00'
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(req, (ip, port))
        data, _ = sock.recvfrom(65535)
        if data[4:5] == b'A':            # сервер просит подтвердить запрос (challenge)
            sock.sendto(req + data[5:9], (ip, port))
            data, _ = sock.recvfrom(65535)
        if data[:4] != b'\xff\xff\xff\xff' or data[4:5] != b'I':
            return None
        return parse_a2s(data[5:])
    except (OSError, ValueError, IndexError):
        return None
    finally:
        sock.close()


def rust_tags(kw):
    """Теги Rust в ответе сервера: mp, cp, qp, born (время создания карты, то есть вайпа), weekly/biweekly/monthly."""
    t = kw.split(',')

    def num(pref):
        for x in t:
            if x.startswith(pref) and x[len(pref):].isdigit():
                return int(x[len(pref):])
    low = [x.lower() for x in t]
    cad = next((c for c in ('biweekly', 'bi-weekly', 'weekly', 'monthly') if c in low), None)
    return {'mp': num('mp'), 'cp': num('cp'), 'born': num('born'), 'cadence': 'biweekly' if cad == 'bi-weekly' else cad,
            'modded': any(x in low for x in ('modded', 'oxide', 'carbon'))}


def a2s_server(host, gport, qhint=None):
    """Опрашивает сервер Rust напрямую. Порт запросов обычно на 1 больше игрового, пробуем несколько."""
    if re.fullmatch(r'\d{1,3}(\.\d{1,3}){3}', host):
        ip = host
    else:
        try:
            ip = socket.gethostbyname(host)
        except OSError:
            raise FindError('Адрес %s не найден. Проверьте название.' % host)
    if not is_public_ip(ip):
        raise FindError('Этот адрес не подходит: нужен публичный сервер.')
    ports = [x for x in dict.fromkeys([qhint, gport + 1, gport, gport + 2, gport - 1]) if x and 1024 <= x <= 65535]
    info = qport = None
    for pt, r in zip(ports, pool.map(lambda x: a2s_info(ip, x), ports)):
        if r:
            info, qport = r, pt
            break
    if not info:
        return None
    tags = rust_tags(info['kw'])
    if 'rust' not in (info['folder'] + info['game']).lower() and tags['born'] is None:
        raise FindError('Это не сервер Rust.')
    return {'id': 'a2s-%s-%d' % (ip, gport), 'kind': 'a2s', 'host': host, 'gport': gport, 'qport': qport,
            'name': info['name'], 'addr': '%s:%d' % (host, gport), 'players': tags['cp'] if tags['cp'] is not None else info['players'],
            'max': tags['mp'] if tags['mp'] is not None else info['max'], 'status': 'online', 'country': '',
            'last_wipe': tags['born'], 'modded': tags['modded'], 'type': tags['cadence'] or '', 'size': None, 'desc': ''}


SRV_ID_RE = re.compile(r'\d{3,9}|a2s-\d{1,3}(?:\.\d{1,3}){3}-\d{2,5}')
srv_cache = {}


def find_servers(q):
    """Адрес из игры («connect IP:порт»), IP:порт, домен:порт, название или ссылка BattleMetrics -> список серверов."""
    q = re.sub(r'^\s*connect\s+', '', (q or '').strip(), flags=re.I).strip(' "\'')
    if not q:
        return []
    m = re.search(r'battlemetrics\.com/servers/[\w-]+/(\d+)', q) or re.fullmatch(r'(\d{3,9})', q)
    if m:
        p = bm_server(m.group(1))
        return [p] if p else []
    m = re.fullmatch(r'([A-Za-z0-9][A-Za-z0-9.-]*\.[A-Za-z0-9-]+|\d{1,3}(?:\.\d{1,3}){3})(?::(\d{2,5}))?', q)
    if m:                                             # адрес: опрашиваем сервер напрямую, сторонние сайты не нужны
        p = a2s_server(m.group(1).lower(), int(m.group(2) or 28015))
        if not p:
            raise FindError('Сервер %s:%s не отвечает на запросы. Проверьте порт из строки connect в игре. Если порта нет в адресе, впишите его: адрес:порт.' % (m.group(1), m.group(2) or 28015))
        srv_cache[p['id']] = (time.time() + 600, p)
        return [p]
    try:                                              # название: ищем через BattleMetrics
        lst = bm_get('/servers', {'filter[game]': 'rust', 'filter[search]': q, 'page[size]': 8}).get('data', [])
    except Exception:
        raise FindError('Поиск по названию сейчас недоступен. Вставьте адрес сервера из игры (строка connect).')
    return [r for r in (bm_parse(x) for x in lst) if r]


def refresh_server(sv_id, sv=None):
    """Свежие данные сервера: напрямую для a2s-серверов, через BattleMetrics для остальных."""
    sv = sv or {}
    if sv_id.startswith('a2s-'):
        c = srv_cache.get(sv_id)
        if c and c[0] > time.time():
            return c[1]
        _, ip, port = sv_id.split('-')
        return a2s_server(sv.get('host') or ip, int(sv.get('gport') or port), sv.get('qport'))
    return bm_server(sv_id, fresh=True)


def apply_server(p):
    """Кладёт свежие данные в реестр. True, если сервер вайпнулся с прошлого раза."""
    with lock:
        sv = db['servers'].setdefault(p['id'], {'id': p['id'], 'wipes': [], 'schedule': {'kind': 'force'}, 'owner': None,
                                                'verified': False, 'listed': False, 'desc': '', 'url': ''})
        old, new = sv.get('last_wipe'), p.get('last_wipe')
        wiped = bool(old and new and new > old + 60)
        if wiped:
            sv['wipes'] = (sv.get('wipes', []) + [new])[-30:]
        for k in ('name', 'addr', 'players', 'max', 'status', 'country', 'modded', 'type', 'size', 'kind', 'host', 'gport', 'qport'):
            sv[k] = p.get(k)
        if new or not old:
            sv['last_wipe'] = new
        if new and not sv['wipes']:
            sv['wipes'] = [new]                    # первый замеченный вайп: точка отсчёта
        sv['updated'] = now()
        save()
        return wiped


def drop_orphan_servers():
    used = set()
    for m in db['myservers'].values():
        used.update(m)
    for k in [k for k, s in db['servers'].items() if not s.get('listed') and k not in used]:
        del db['servers'][k]


def notify_wipes(ids):
    for i in ids:
        sv = db['servers'].get(i)
        if not sv:
            continue
        text = '🧹 <b>%s</b> вайпнулся\nПоследний вайп: %s UTC\n%s' % (
            hesc(sv['name']), datetime.fromtimestamp(sv['last_wipe'], timezone.utc).strftime('%d.%m %H:%M'),
            'connect ' + sv['addr'] if i.startswith('a2s-') else 'https://www.battlemetrics.com/servers/rust/' + i)
        for sid, m in list(db['myservers'].items()):
            if i in m and m[i].get('alert', True):
                chat = chat_of(sid)
                if chat:
                    tg(chat, text)
                    time.sleep(0.05)


def poll_servers():
    try:
        with lock:
            ids = [i for i, s in db['servers'].items() if s.get('listed') or any(i in m for m in db['myservers'].values())]
        wiped = []
        for i in ids:
            try:
                with lock:
                    old = dict(db['servers'][i])
                srv_cache.pop(i, None)
                p = refresh_server(i, old)
                if p and apply_server(p):
                    wiped.append(i)
            except Exception as e:
                print('server %s: %s' % (i, e), file=sys.stderr)
            if not i.startswith('a2s-'):
                time.sleep(1.2)                           # не превышаем лимиты BattleMetrics
        notify_wipes(wiped)
    except Exception as e:
        print('servers:', e, file=sys.stderr)


def guess_wipe(sv):
    """Свой вайп сервера: по замеченной истории или по типу вайпов (weekly/biweekly), примерно."""
    w = sv.get('wipes') or []
    if len(w) >= 3:
        gaps = [b - a for a, b in zip(w, w[1:])][-4:]
        if max(gaps) - min(gaps) <= 1.5 * 86400 and 3 * 86400 <= sum(gaps) / len(gaps) <= 35 * 86400:
            g = w[-1] + int(sum(gaps) / len(gaps))
            if g > now():
                return g
    period = {'weekly': 7, 'biweekly': 14}.get((sv.get('type') or '').lower())
    if period and sv.get('last_wipe'):
        g = sv['last_wipe'] + period * 86400
        return g if g > now() else None
    return None


def srv_view(sv, user=None):
    nw = next_wipe(sv)
    me = user['sid'] if user else None
    return {'id': sv['id'], 'name': sv.get('name'), 'addr': sv.get('addr'), 'players': sv.get('players'), 'max': sv.get('max'),
            'status': sv.get('status'), 'country': sv.get('country'), 'modded': sv.get('modded'), 'type': sv.get('type'),
            'last_wipe': sv.get('last_wipe'), 'schedule': sv.get('schedule') or {'kind': 'force'}, 'next_wipe': nw,
            'next_is_force': nw == force_wipe_ts(), 'guess': guess_wipe(sv), 'desc': sv.get('desc', ''), 'url': sv.get('url', ''),
            'mine': bool(me and sv.get('owner') == me), 'following': bool(me and sv['id'] in db['myservers'].get(me, {}))}


# ---------------- рекламные баннеры (public/banners.json) ----------------
def load_banners():
    """Читает banners.json при каждом запросе: правите файл, и всё сразу обновляется."""
    try:
        with open(os.path.join(HERE, 'public', 'banners.json'), encoding='utf-8-sig') as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {'contact': None, 'slots': []}
    today = time.strftime('%Y-%m-%d')
    c = data.get('contact')
    contact = c if isinstance(c, str) and re.fullmatch(r'@[A-Za-z0-9_]{5,32}', c) else None
    slots = []
    for x in data.get('slots') or []:
        if not isinstance(x, dict):
            continue
        img, url = str(x.get('image', '')), str(x.get('url', ''))
        if not (img.startswith('https://') and url.startswith('https://')):
            continue                                  # только https, иначе пропускаем
        if x.get('from') and str(x['from']) > today:
            continue
        if x.get('until') and str(x['until']) < today:
            continue
        slots.append({'position': x.get('position') if x.get('position') in ('home', 'profile', 'catalog') else 'profile',
                      'image': img[:500], 'url': url[:500], 'title': clean(x.get('title'), 80)})
    return {'contact': contact, 'slots': slots[:20]}


# ---------------- лимиты ----------------
rl, daily = {}, {}


def rate_ok(key, limit, window=60):
    t = time.time()
    a = [x for x in rl.get(key, []) if x > t - window]
    ok = len(a) < limit
    if ok:
        a.append(t)
    rl[key] = a
    if len(rl) > 20000:
        rl.clear()
    return ok


def lookup_ok(user):
    if not MULTI:
        return True
    k = (user['sid'], time.strftime('%Y-%m-%d'))
    if len(daily) > 20000:
        daily.clear()
    daily[k] = daily.get(k, 0) + 1
    return daily[k] <= LOOKUPS_PER_DAY and rate_ok(('p', user['sid']), 20)


# ---------------- HTTP ----------------
CSP = ("default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
       "font-src https://fonts.gstatic.com; img-src 'self' data: https:; connect-src 'self'; frame-ancestors 'none'")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def raw(self, code, data, ctype, extra=()):
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('X-Content-Type-Options', 'nosniff')
        if ctype.startswith('text/html'):
            self.send_header('Content-Security-Policy', CSP)
        for k, v in extra:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def send(self, code, obj, extra=()):
        self.raw(code, json.dumps(obj, ensure_ascii=False).encode('utf-8'), 'application/json; charset=utf-8', extra)

    def redirect(self, url, extra=()):
        self.raw(302, b'', 'text/plain', [('Location', url)] + list(extra))

    def body(self, mx=3_000_000):
        n = int(self.headers.get('Content-Length') or 0)
        if n > mx:
            raise ValueError('Слишком большой запрос')
        return self.rfile.read(n) if n else b''

    def jbody(self):
        try:
            return json.loads(self.body(100_000) or b'{}')
        except ValueError:
            return {}

    def token(self):
        try:
            c = cookies.SimpleCookie(self.headers.get('Cookie', ''))
            return c['rt_session'].value if 'rt_session' in c else None
        except Exception:
            return None

    def user(self):
        if not MULTI:
            return LOCAL_USER
        tok = self.token()
        with lock:
            s = db['sessions'].get(tok) if tok else None
            if s and s['exp'] > now():
                return db['users'].get(s['sid'])
        return None

    def cookie(self, value, age):
        return ('Set-Cookie', 'rt_session=%s; Path=/; HttpOnly; SameSite=Lax; Max-Age=%d%s' % (
            value, age, '; Secure' if PUBLIC_URL.startswith('https') else ''))

    def do_GET(self):
        self.route('GET')

    def do_POST(self):
        self.route('POST')

    def route(self, method):
        u = urllib.parse.urlsplit(self.path)
        P, Q = u.path, dict(urllib.parse.parse_qsl(u.query))
        try:
            if method == 'POST' and self.headers.get('x-rt') != '1':
                return self.send(403, {'error': 'forbidden'})
            self.dispatch(method, P, Q)
        except SteamError as e:
            self.send(429 if e.status == 429 else 502,
                      {'error': 'Steam ограничил запросы, подождите минуту.' if e.status == 429 else 'Ошибка: ' + str(e)})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            try:
                self.send(502, {'error': 'Ошибка: %s' % e})
            except Exception:
                pass

    def page(self, name):
        with open(os.path.join(HERE, 'public', name), 'rb') as f:
            self.raw(200, f.read(), 'text/html; charset=utf-8')

    def rp_api(self, method, P, user):
        if HUB is not None:
            if not HUB.available():
                return self.send(403, {'error': 'Rust+ не включён на этом сайте.'})
            if method == 'GET' and P == '/api/rp/state':
                return self.send(200, HUB.snapshot(user['sid']))
            try:   # мост заводится только действиями, которым он нужен: так пустые запросы не занимают места
                R = HUB.bridge(user['sid'], create=(method == 'POST' and P in ('/api/rp/server/add', '/api/rp/fcm/save')))
            except rustplus_bridge.RPError as e:
                return self.send(400, {'error': str(e)})
            if R is None:
                return self.send(400 if method == 'POST' else 404, {'error': 'Сначала добавьте сервер или данные FCM.'})
            try:
                return self.rp_run(R, method, P)
            finally:
                HUB.release_if_empty(user['sid'])
        elif RP is None or (MULTI and user['sid'] != RP_OWNER):
            return self.send(403, {'error': 'Rust+ доступен только владельцу сайта.'})
        return self.rp_run(RP, method, P)

    def rp_run(self, R, method, P):
        try:
            if method == 'GET' and P == '/api/rp/state':
                return self.send(200, R.snapshot())
            if method != 'POST':
                return self.send(405, {'error': 'method not allowed'})
            b = self.jbody()
            if P == '/api/rp/server/add':
                sid = R.add_server(b.get('ip'), b.get('port'), b.get('steamId'), b.get('token'), clean(b.get('name'), 80))
                return self.send(200, {'ok': True, 'id': sid})
            if P == '/api/rp/server/remove':
                R.remove_server(clean(b.get('id'), 300))
            elif P == '/api/rp/fcm/save':
                return self.send(200, {'ok': True, 'result': R.save_fcm(b.get('json'))})
            elif P == '/api/rp/fcm/remove':
                R.remove_fcm()
            elif P == '/api/rp/server/set':
                R.set_server(clean(b.get('id'), 300), chat=b.get('chat') if 'chat' in b else None,
                              say=b.get('say') if 'say' in b else None)
            elif P == '/api/rp/device/add':
                R.add_device(clean(b.get('server'), 300), b.get('entity'), clean(b.get('name'), 60))
            elif P == '/api/rp/device/remove':
                R.remove_device(clean(b.get('id'), 400))
            elif P == '/api/rp/device/set':
                R.set_device(clean(b.get('id'), 400), name=b.get('name') if 'name' in b else None,
                              alert=b.get('alert') if 'alert' in b else None,
                              upkeep_h=b.get('upkeepH') if 'upkeepH' in b else None)
            elif P == '/api/rp/switch':
                return self.send(200, {'ok': True, 'value': R.switch(clean(b.get('id'), 400), bool(b.get('on')))})
            elif P == '/api/rp/refresh':
                R.refresh_now()
            else:
                return self.send(404, {'error': 'not found'})
            return self.send(200, {'ok': True})
        except rustplus_bridge.RPError as e:
            return self.send(400, {'error': str(e)})

    def dispatch(self, method, P, Q):
        if P in ('/', '/index.html'):
            return self.page('index.html')
        if P == '/privacy':
            return self.page('privacy.html')

        # --- вход и выход ---
        if P == '/auth/login':
            return self.redirect(openid_login_url() if MULTI else '/')
        if P == '/auth/callback':
            sid = openid_verify(Q) if MULTI else None
            if not sid:
                return self.raw(400, 'Не удалось войти через Steam. Вернитесь на сайт и попробуйте ещё раз.'.encode('utf-8'), 'text/plain; charset=utf-8')
            return self.redirect('/', [self.cookie(login_user(sid), 30 * 86400)])
        if P == '/auth/logout' and method == 'POST':
            tok = self.token()
            with lock:
                db['sessions'].pop(tok, None)
                save()
            return self.send(200, {'ok': True}, [self.cookie('', 0)])

        user = self.user()
        if P == '/api/me':
            chat = user_chat(user) if user else None
            me = {'version': APP_VERSION, 'mode': 'multi' if MULTI else 'local', 'user': None, 'tz': TZ, 'pollSec': POLL_SEC, 'banMin': BAN_MIN,
                  'rustplus': (HUB is not None and HUB.available()) or
                              (RP is not None and (not MULTI or bool(user and user['sid'] == RP_OWNER))),
                  'maxWatch': MAX_WATCH, 'telegram': {'configured': bool(TG_TOKEN), 'linked': bool(chat), 'bot': BOT_USERNAME}}
            if user:
                me['user'] = {'sid': user['sid'], 'name': user['name'], 'avatar': user.get('avatar', ''),
                              'optout': user['sid'] in db['optout'], 'admin': user['sid'] in ADMINS}
            return self.send(200, me)
        if P.startswith('/api/') and not user:
            return self.send(401, {'error': 'Войдите через Steam', 'login': True})

        if P == '/api/banners':
            return self.send(200, load_banners())

        # --- Rust+: умные устройства (только локальный режим) ---
        if P.startswith('/api/rp/'):
            return self.rp_api(method, P, user)

        # --- профили ---
        if P == '/api/player':
            if not lookup_ok(user):
                return self.send(429, {'error': 'Слишком много поисков. Подождите минуту или попробуйте завтра.'})
            sid = resolve(Q.get('q'))
            if not sid:
                return self.send(404, {'error': 'Профиль не найден. Проверьте SteamID или ссылку.'})
            d = player(sid)
            if not d:
                return self.send(404, {'error': 'Такого аккаунта нет.'})
            with lock:
                opt = sid in db['optout']
            if not opt:
                record_name(sid, d['profile'].get('personaname'))
            with lock:
                d['names'] = [] if opt else list(db['names'].get(sid, []))
                d['tracked'] = pub(user, sid) if sid in W(user) and sid in db['players'] else None
                d['optout'] = opt
            d['serverInfo'] = server_name(d['profile'].get('gameserverip')) if d['profile'].get('gameid') == RUST else None
            return self.send(200, d)

        # --- слежка ---
        if P == '/api/tracked':
            with lock:
                recs = [pub(user, t) for t in W(user) if t in db['players']]

            def add(o):
                l = o.get('last') or {}
                sn = server_name(l.get('server')) if l.get('gameid') == RUST else None
                o['serverName'] = sn['name'] if sn else None
                return o
            return self.send(200, list(pool.map(add, recs)))

        if P == '/api/track' and method == 'POST':
            b = self.jbody()
            sid = b.get('id')
            if not is_id(sid):
                return self.send(400, {'error': 'Некорректный SteamID'})
            with lock:
                if sid in db['optout']:
                    return self.send(403, {'error': 'Этот игрок отказался от слежки.'})
                if sid in W(user):
                    return self.send(200, pub(user, sid))
                if len(W(user)) >= MAX_WATCH:
                    return self.send(400, {'error': 'Лимит слежки: %d игроков. Уберите кого-нибудь из списка.' % MAX_WATCH})
                exists = sid in db['players']
            if not exists:
                lst = status([sid], 0)
                if not lst:
                    return self.send(404, {'error': 'Аккаунт не найден'})
                s = lst[0]
                bn = dig(safe(steam, 'ISteamUser/GetPlayerBans/v1/', {'steamids': sid}, 0), 'players', 0)
            with lock:
                if not exists and sid not in db['players']:
                    db['players'][sid] = {
                        'id': sid, 'name': s['name'], 'avatar': s['avatar'], 'added': now(),
                        'last': {'state': s['state'], 'gameid': s['gameid'], 'game': s['game'], 'server': s['server'], 't': now()},
                        'bans': {'vac': bn['NumberOfVACBans'], 'game': bn['NumberOfGameBans'], 'community': bn['CommunityBanned'],
                                 'econ': bn['EconomyBan'], 'days': bn['DaysSinceLastBan']} if bn else None,
                        'heat': [[0, 0, 0] for _ in range(168)], 'events': []}
                    record_name(sid, s['name'])
                W(user)[sid] = {'tags': [], 'note': '', 'group': clean(b.get('group'), 30), 'alertRust': False, 'added': now()}
                save()
                return self.send(200, pub(user, sid))

        if P == '/api/untrack' and method == 'POST':
            b = self.jbody()
            with lock:
                W(user).pop(b.get('id'), None)
                drop_orphans()
                save()
            return self.send(200, {'ok': True})

        if P == '/api/meta' and method == 'POST':
            b = self.jbody()
            with lock:
                m = W(user).get(b.get('id'))
                if m is None or b.get('id') not in db['players']:
                    return self.send(404, {'error': 'Игрок не в слежке'})
                if isinstance(b.get('tags'), list):
                    tags = []
                    for x in b['tags']:
                        x = clean(x, 24)
                        if x and x not in tags:
                            tags.append(x)
                    m['tags'] = tags[:10]
                if b.get('note') is not None:
                    m['note'] = clean(b['note'], 1000)
                if b.get('group') is not None:
                    m['group'] = clean(b['group'], 30)
                if b.get('alertRust') is not None:
                    m['alertRust'] = bool(b['alertRust'])
                save()
                return self.send(200, pub(user, b['id']))

        if P == '/api/history':
            sid = Q.get('id')
            with lock:
                r = db['players'].get(sid) if sid in W(user) else None
                return self.send(200, {'heat': r['heat'] if r else None, 'events': list(r['events']) if r else [],
                                       'names': list(db['names'].get(sid, [])), 'tz': TZ})

        if P == '/api/rating':
            if MULTI and not rate_ok(('r', user['sid']), 4):
                return self.send(429, {'error': 'Рейтинг можно обновлять не чаще 4 раз в минуту.'})
            g = Q.get('group') or ''
            with lock:
                recs = [(t, m.get('group', '')) for t, m in W(user).items() if t in db['players'] and (not g or m.get('group') == g)]

            def one(item):
                d = safe(player, item[0])
                if not d:
                    return None
                return {'id': item[0], 'name': d['profile'].get('personaname'), 'avatar': d['profile'].get('avatarfull'),
                        'group': item[1], 'm': d['m'], 'public': d['isPublic']}
            return self.send(200, [x for x in pool.map(one, recs) if x])

        if P == '/api/servers':
            by = {}
            with lock:
                for t, m in W(user).items():
                    r = db['players'].get(t)
                    l = (r or {}).get('last') or {}
                    if l.get('gameid') == RUST:
                        by.setdefault(l.get('server') or '?', []).append(
                            {'id': t, 'name': r['name'], 'avatar': r['avatar'], 'group': m.get('group', '')})
            rows = [{'addr': None if a == '?' else a, 'info': None if a == '?' else server_name(a), 'players': pl}
                    for a, pl in by.items()]
            rows.sort(key=lambda x: -len(x['players']))
            return self.send(200, rows)

        if P == '/api/avatar':
            u = urllib.parse.urlsplit(Q.get('u') or '')
            host = u.hostname or ''
            if u.scheme != 'https' or not (host.endswith('steamstatic.com') or host.endswith('akamaihd.net')):
                return self.send(400, {'error': 'bad url'})
            try:
                data, hd = fetch(u.geturl())
            except Exception:
                return self.send(404, {'error': 'no avatar'})
            return self.raw(200, data, hd.get('Content-Type') or 'image/jpeg', [('Cache-Control', 'public, max-age=86400')])

        # --- вайпы ---
        if P == '/api/wipe':
            return self.send(200, {'force': force_wipe_ts(), 'prev': prev_force_wipe_ts(), 'now': now()})

        if P == '/api/srv/search':
            if MULTI and not rate_ok(('bm', user['sid']), 10):
                return self.send(429, {'error': 'Слишком много поисков серверов, подождите минуту.'})
            try:
                found = find_servers(Q.get('q'))
            except FindError as e:
                return self.send(404, {'error': str(e)})
            except Exception:
                return self.send(502, {'error': 'Не удалось связаться с сервером. Попробуйте позже.'})
            if not found:
                return self.send(404, {'error': 'Сервер не найден. Вставьте адрес из игры (строка connect IP:порт).'})
            out = []
            with lock:
                for p in found:
                    sv = dict(db['servers'].get(p['id'], {'id': p['id'], 'schedule': {'kind': 'force'}}))
                    sv.update({k: p[k] for k in ('name', 'addr', 'players', 'max', 'status', 'country', 'modded', 'type', 'last_wipe')})
                    out.append(srv_view(sv, user))
            return self.send(200, out)

        if P == '/api/srv/mine':
            with lock:
                out = []
                for i, m in db['myservers'].get(user['sid'], {}).items():
                    if i in db['servers']:
                        v = srv_view(db['servers'][i], user)
                        v['alert'] = m.get('alert', True)
                        out.append(v)
            return self.send(200, out)

        if P == '/api/srv/follow' and method == 'POST':
            i = str(self.jbody().get('id', ''))
            if not SRV_ID_RE.fullmatch(i):
                return self.send(400, {'error': 'Некорректный сервер'})
            with lock:
                mine = db['myservers'].setdefault(user['sid'], {})
                if i in mine:
                    return self.send(200, {'ok': True})
                if len(mine) >= MAX_MY_SERVERS:
                    return self.send(400, {'error': 'Лимит: %d серверов в вашем списке.' % MAX_MY_SERVERS})
                known = i in db['servers']
                if not known and len(db['servers']) >= MAX_SERVERS:
                    return self.send(400, {'error': 'Достигнут общий лимит серверов на сайте.'})
            if not known:
                try:
                    c = srv_cache.get(i)
                    p = c[1] if c and c[0] > time.time() else refresh_server(i)
                except FindError as e:
                    return self.send(404, {'error': str(e)})
                except Exception:
                    return self.send(502, {'error': 'Не удалось связаться с сервером. Попробуйте позже.'})
                if not p:
                    return self.send(404, {'error': 'Сервер Rust не найден'})
                apply_server(p)
            with lock:
                db['myservers'].setdefault(user['sid'], {})[i] = {'added': now(), 'alert': True}
                save()
            return self.send(200, {'ok': True})

        if P == '/api/srv/unfollow' and method == 'POST':
            i = str(self.jbody().get('id', ''))
            with lock:
                db['myservers'].get(user['sid'], {}).pop(i, None)
                drop_orphan_servers()
                save()
            return self.send(200, {'ok': True})

        if P == '/api/srv/alert' and method == 'POST':
            b = self.jbody()
            with lock:
                m = db['myservers'].get(user['sid'], {}).get(str(b.get('id')))
                if m is None:
                    return self.send(404, {'error': 'Сервера нет в вашем списке'})
                m['alert'] = bool(b.get('on'))
                save()
            return self.send(200, {'ok': True})

        if P == '/api/srv/catalog':
            with lock:
                rows = [srv_view(s, user) for s in db['servers'].values() if s.get('listed') and s.get('verified')]
            rows.sort(key=lambda r: -(r['players'] or 0))
            return self.send(200, rows)

        if P == '/api/srv/owned':
            with lock:
                return self.send(200, [srv_view(s, user) | {'listed': s.get('listed')} for s in db['servers'].values() if s.get('owner') == user['sid']])

        if P == '/api/srv/claim' and method == 'POST':
            i = str(self.jbody().get('id', ''))
            if not re.fullmatch(r'\d{3,9}', i):          # подтверждение владельца работает через BattleMetrics
                return self.send(400, {'error': 'Некорректный сервер'})
            with lock:
                code = 'rtv-' + secrets.token_hex(4)
                db['claims'].setdefault(user['sid'], {})[i] = {'code': code, 'ts': now()}
                for k in [k for k, c in db['claims'][user['sid']].items() if c['ts'] < now() - 7 * 86400]:
                    del db['claims'][user['sid']][k]
                save()
            return self.send(200, {'code': code})

        if P == '/api/srv/verify' and method == 'POST':
            if MULTI and not rate_ok(('vf', user['sid']), 6):
                return self.send(429, {'error': 'Подождите минуту перед следующей проверкой.'})
            i = str(self.jbody().get('id', ''))
            with lock:
                cl = db['claims'].get(user['sid'], {}).get(i)
            if not cl or cl['ts'] < now() - 7 * 86400:
                return self.send(400, {'error': 'Сначала нажмите «Я владелец» и получите код.'})
            try:
                p = bm_server(i, fresh=True)
            except Exception:
                return self.send(502, {'error': 'BattleMetrics не ответил. Попробуйте позже.'})
            if not p:
                return self.send(404, {'error': 'Сервер Rust не найден'})
            if cl['code'] not in p['desc']:
                return self.send(400, {'error': 'Кода пока нет в описании сервера. BattleMetrics обновляет данные с задержкой в несколько минут. Проверьте описание и попробуйте позже.'})
            with lock:
                if i not in db['servers'] and len(db['servers']) >= MAX_SERVERS:
                    return self.send(400, {'error': 'Достигнут общий лимит серверов на сайте.'})
            apply_server(p)
            with lock:
                sv = db['servers'][i]
                sv.update(owner=user['sid'], verified=True, listed=True)
                db['claims'][user['sid']].pop(i, None)
                save()
                return self.send(200, srv_view(sv, user))

        if P in ('/api/srv/update', '/api/srv/delist') and method == 'POST':
            b = self.jbody()
            with lock:
                sv = db['servers'].get(str(b.get('id')))
                if not sv or not (sv.get('owner') == user['sid'] or user['sid'] in ADMINS):
                    return self.send(403, {'error': 'Это не ваш сервер'})
                if P == '/api/srv/delist':
                    sv.update(listed=False, verified=False, owner=None)
                    drop_orphan_servers()
                else:
                    sv['schedule'] = clean_schedule(b.get('schedule'))
                    sv['desc'] = clean(b.get('desc'), 200)
                    u = str(b.get('url') or '').strip()
                    sv['url'] = u[:200] if u.startswith('https://') else ''
                    sv['listed'] = bool(b.get('listed', True))
                save()
                return self.send(200, {'ok': True})

        # --- Telegram ---
        if P == '/api/tg/link' and method == 'POST':
            if not MULTI:
                return self.send(400, {'error': 'В локальном режиме впишите TG_CHAT_ID в .env'})
            if not TG_TOKEN or not BOT_USERNAME:
                return self.send(400, {'error': 'Бот не настроен на сервере или ещё запускается. Попробуйте через минуту.'})
            code = secrets.token_hex(8)
            with lock:
                user['link_code'], user['link_exp'] = code, now() + 900
                save()
            return self.send(200, {'url': 'https://t.me/%s?start=%s' % (BOT_USERNAME, code)})

        if P == '/api/tg/unlink' and method == 'POST':
            with lock:
                user.pop('tg', None)
                save()
            return self.send(200, {'ok': True})

        if P == '/api/share' and method == 'POST':
            chat = user_chat(user)
            if not chat:
                return self.send(400, {'error': 'Сначала подключите Telegram во вкладке «Настройки».'})
            png = self.body()
            ok = tg_photo(chat, png, hesc(clean(Q.get('cap'), 500)))
            return self.send(200 if ok else 502, {'ok': True} if ok else {'error': 'Telegram не принял картинку. Попробуйте подключить бота заново.'})

        if P == '/api/test-telegram' and method == 'POST':
            chat = user_chat(user)
            if not chat:
                return self.send(400, {'error': 'Telegram не подключён.'})
            if tg(chat, '✅ Rust Tracker подключён к этому чату.'):
                return self.send(200, {'ok': True})
            return self.send(502, {'error': 'Telegram не ответил. Напишите боту /start и подключите заново.'})

        # --- приватность ---
        if P == '/api/optout' and method == 'POST':
            if not MULTI:
                return self.send(400, {'error': 'Доступно только в публичном режиме'})
            on = bool(self.jbody().get('on'))
            me = user['sid']
            with lock:
                if on:
                    if me not in db['optout']:
                        db['optout'].append(me)
                    for w in db['watch'].values():
                        w.pop(me, None)
                    db['players'].pop(me, None)
                    db['names'].pop(me, None)
                elif me in db['optout']:
                    db['optout'].remove(me)
                save()
            return self.send(200, {'optout': on})

        if P == '/api/delete-me' and method == 'POST':
            if not MULTI:
                return self.send(400, {'error': 'Доступно только в публичном режиме'})
            me = user['sid']
            if HUB is not None:
                HUB.purge(me)   # до блокировки: остановка моста ждёт его цикл, а тот берёт эту же блокировку
            with lock:
                db['users'].pop(me, None)
                db['watch'].pop(me, None)
                db['myservers'].pop(me, None)
                db['claims'].pop(me, None)
                for sv in db['servers'].values():
                    if sv.get('owner') == me:
                        sv.update(owner=None, verified=False, listed=False)
                drop_orphan_servers()
                db['sessions'] = {k: v for k, v in db['sessions'].items() if v['sid'] != me}
                drop_orphans()
                save()
            return self.send(200, {'ok': True}, [self.cookie('', 0)])

        self.raw(404, b'Not found', 'text/plain')


def loop(fn, interval, delay):
    time.sleep(delay)
    while True:
        fn()
        time.sleep(interval)


def main():
    if not KEY or KEY.startswith('сюда'):
        sys.exit('Нет STEAM_API_KEY. Скопируйте .env.example в .env и вставьте ключ.')
    threading.Thread(target=lambda: [flush() or time.sleep(5) for _ in iter(int, 1)], daemon=True).start()
    global RP, HUB
    if MULTI and RP_KEY:        # публичный сайт: Rust+ для всех, токены шифруются ключом RUSTPLUS_KEY
        try:
            HUB = rustplus_hub.Hub(db, lock, save, lambda uid, text: tg(chat_of(uid), text), os.path.join(HERE, 'data'),
                                   RP_KEY, RP_POLL, RP_PREFIX, RP_MAX_USERS, (RP_USER_SERVERS, RP_USER_DEVICES))
            HUB.start()
        except Exception as e:
            HUB = None
            print('Rust+ для всех выключен: %s' % e)
    elif not MULTI or RP_OWNER:   # без ключа на публичном сайте Rust+ включается только для владельца (RUSTPLUS_OWNER)
        RP = rustplus_bridge.Bridge(db, lock, save, lambda text: tg(chat_of(RP_OWNER if MULTI else 'local'), text),
                                    os.path.join(HERE, 'data'), RP_POLL, RP_FCM_FILE or None, RP_PREFIX)
        RP.start()
    for fn, iv, dl in ((poll, POLL_SEC, 3), (check_bans, BAN_MIN * 60, 15), (poll_servers, SERVER_POLL_MIN * 60, 30)):
        threading.Thread(target=loop, args=(fn, iv, dl), daemon=True).start()
    if TG_TOKEN and MULTI:
        threading.Thread(target=bot_loop, daemon=True).start()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    srv.daemon_threads = True
    print('Rust Tracker (%s): %s' % ('публичный режим' if MULTI else 'локальный режим', PUBLIC_URL or 'http://localhost:%s' % PORT))
    print('Telegram: ' + ('бот включён' if TG_TOKEN else 'не настроен'))
    if RP is not None or HUB is not None:
        print('Rust+: ' + ('библиотека rustplus найдена' if rustplus_bridge.rp else 'нужна библиотека: pip install rustplus'))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        flush()


if __name__ == '__main__':
    main()
