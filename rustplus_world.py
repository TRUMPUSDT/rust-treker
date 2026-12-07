#!/usr/bin/env python3
"""Мир сервера для Rust+: смерти тимейтов, события на нефтевышках, команды в командном чате игры.

Подмешивается в Bridge (rustplus_bridge.py). Все методы работают в asyncio-цикле моста.
Всё, что связано с нефтевышками, определяется по меткам карты и их расстоянию до вышки,
это приблизительная логика, а не точное событие игры.
"""
import asyncio
import collections
import re
import time

try:
    import rustplus as rp
except Exception:
    rp = None

CELL = 146.28571428571428      # размер клетки сетки карты Rust, метры
M_CH47, M_CARGO, M_CRATE, M_HELI = 4, 5, 6, 8
CHAT_LIMIT = 120               # в чате Rust сообщение ограничено примерно 128 символами
RIG_CH47_M, RIG_CRATE_M = 400, 250

MON_NAMES = {
    'large_oil_rig': 'Большая нефть', 'oil_rig_small': 'Малая нефть', 'airfield_display_name': 'Аэродром',
    'bandit_camp': 'Лагерь бандитов', 'outpost': 'Город (Outpost)', 'dome_monument_name': 'Купол',
    'excavator': 'Экскаватор', 'ferry_terminal': 'Паромный терминал', 'gas_station': 'Заправка',
    'harbor_display_name': 'Порт', 'harbor_2_display_name': 'Порт', 'junkyard_display_name': 'Свалка',
    'launchsite': 'Космодром', 'lighthouse_display_name': 'Маяк', 'military_tunnel_display_name': 'Военные туннели',
    'mining_outpost_display_name': 'Шахтёрский аванпост', 'missile_silo_monument': 'Ракетная шахта',
    'power_plant_display_name': 'Электростанция', 'water_treatment_plant_display_name': 'Водоочистная станция',
    'sewer_display_name': 'Канализация', 'satellite_dish_display_name': 'Спутниковая тарелка',
    'train_yard_display_name': 'Ж/д депо', 'supermarket': 'Супермаркет', 'underwater_lab': 'Подводная лаборатория',
    'arctic_base_a': 'Арктическая станция', 'abandoned_military_base': 'Заброшенная база',
    'fishing_village_display_name': 'Рыбацкая деревня', 'large_fishing_village_display_name': 'Большая рыбацкая деревня',
}
HELP = ('Команды: !sw <имя> on/off, !upkeep, !alarms, !status, !death, !team, !events')


def _get(o, name, default=None):
    if isinstance(o, dict):
        return o.get(name, default)
    return getattr(o, name, default)


def _int(x, d=0):
    try:
        return int(getattr(x, 'value', x))
    except Exception:
        return d


def _float(x, d=0.0):
    try:
        return float(x)
    except Exception:
        return d


def is_err(r):
    return r is None or type(r).__name__ == 'RustError'


def reason(r):
    return str(getattr(r, 'reason', None) or r or 'нет ответа')


def _esc(s):
    return str('' if s is None else s).replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')


def _hm(sec):
    h, m = int(sec // 3600), int(sec % 3600 // 60)
    return '%d ч %d мин' % (h, m) if h else '%d мин' % m


def _ago(sec):
    sec = max(0, int(sec))
    return 'только что' if sec < 60 else _hm(sec) + ' назад'


def grid(x, y, size):
    """Клетка карты в виде «K12»: колонка буквой слева направо, строка числом сверху вниз."""
    if not size:
        return '?'
    x, y = min(max(x, 0), size - 1), min(max(y, 0), size - 1)
    col, row = int(x // CELL), int((size - y) // CELL)
    s, n = '', col
    while True:
        s = chr(65 + n % 26) + s
        n = n // 26 - 1
        if n < 0:
            break
    return '%s%d' % (s, row)


def mon_label(token):
    t = str(token or '')
    if t in MON_NAMES:
        return MON_NAMES[t]
    return re.sub(r'_?display_name$', '', t).replace('_', ' ').strip().capitalize() or '?'


def _chunks(text, limit=CHAT_LIMIT):
    out, cur = [], ''
    for word in str(text).replace('\n', ' | ').split(' '):
        while len(word) > limit:
            if cur:
                out.append(cur)
                cur = ''
            out.append(word[:limit])
            word = word[limit:]
        if len(cur) + len(word) + (1 if cur else 0) > limit:
            out.append(cur)
            cur = word
        else:
            cur = (cur + ' ' + word) if cur else word
    if cur:
        out.append(cur)
    return out


ALIASES = {
    'help': ('help', 'помощь', 'хелп', 'команды'), 'sw': ('sw', 'switch', 'свитч', 'вкл'),
    'upkeep': ('upkeep', 'tc', 'шкаф', 'апкип'), 'alarms': ('alarms', 'alarm', 'сигналки', 'сигнализации'),
    'status': ('status', 'статус'), 'death': ('death', 'смерть', 'умер'),
    'team': ('team', 'тима', 'команда'), 'events': ('events', 'event', 'ивенты', 'ивент'),
}
CMD = {a: k for k, v in ALIASES.items() for a in v}
ON, OFF = ('on', '1', 'вкл', 'включить', 'включи'), ('off', '0', 'выкл', 'выключить', 'выключи')


class WorldMixin:
    def _world_init_state(self, prefix='!', world_sec=5):
        self.prefix = (prefix or '!')[:3]
        self.world_sec = world_sec
        self.world, self.feed, self.wtasks = {}, {}, {}
        self.chat_regs = set()
        self.cmd_last = {}
        self.map_retry_sec = 120

    # ---------------- запуск и остановка ----------------
    async def _world_start(self, sid, sock, info):
        self._world_stop(sid)
        w = self.world[sid] = {'size': _int(_get(info, 'map_size')), 'mons': [], 'team': None, 'markers': None,
                               'death': None, 'now': {}, 'chat_t': time.time(), 'rigs': {}, 'map_next': 0,
                               'map_msg': 'загружается'}
        await self._load_monuments(sid, sock, w)
        self._chat_register(sid)
        self.wtasks[sid] = asyncio.ensure_future(self._world_task(sid, sock))

    async def _load_monuments(self, sid, sock, w):
        """Монументы (вышки, лагеря и т.д.) берутся из карты сервера: get_raw_map_data() даёт RustMap.monuments."""
        w['map_next'] = time.time() + self.map_retry_sec
        last = 'в библиотеке нет метода карты'
        for name in ('get_raw_map_data', 'get_map_info', 'get_monuments'):
            fn = getattr(sock, name, None)
            if not fn:
                continue
            try:
                mp = await asyncio.wait_for(fn(), 45)
            except asyncio.TimeoutError:
                last = 'сервер долго отдаёт карту'
                continue
            except Exception as e:
                last = str(e)
                continue
            if is_err(mp):
                last = reason(mp)
                continue
            mons = _get(mp, 'monuments', mp if isinstance(mp, list) else [])
            w['mons'] = [(str(_get(m, 'token') or ''), _float(_get(m, 'x')), _float(_get(m, 'y'))) for m in mons or []]
            if not w['size']:
                w['size'] = _int(_get(mp, 'width'))
            if w['mons']:
                w['map_msg'] = 'монументов: %d' % len(w['mons'])
                self.log('карта сервера загружена: %d монументов' % len(w['mons']))
                return True
            last = 'карта пришла без монументов'
        w['map_msg'] = 'нет данных карты (%s)' % last
        self.log('карта сервера не загружена: %s. Повторю через %d с' % (last, self.map_retry_sec))
        return False

    def _world_stop(self, sid):
        t = self.wtasks.pop(sid, None)
        if t:
            t.cancel()

    async def _world_task(self, sid, sock):
        while self.socks.get(sid) is sock:
            try:
                await self._world_tick(sid, sock)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log('мир сервера %s: %s' % (sid, e))
            await asyncio.sleep(self.world_sec)

    async def _world_tick(self, sid, sock):
        w = self.world.get(sid)
        if w is None or sid not in self.srvs():
            return
        if not w['mons'] and time.time() >= w['map_next']:
            await self._load_monuments(sid, sock, w)
        team = await asyncio.wait_for(sock.get_team_info(), 15)
        if not is_err(team):
            await self._team_diff(sid, w, team)
        await asyncio.sleep(0.4)
        mk = await asyncio.wait_for(sock.get_markers(), 15)
        if not is_err(mk):
            await self._marker_diff(sid, w, mk)
        if sid not in self.chat_regs and hasattr(sock, 'get_team_chat'):
            await self._chat_poll(sid, sock, w)

    # ---------------- события ----------------
    def _where(self, w, x, y):
        near = ''
        best = 250.0
        for token, mx, my in w['mons']:
            d = ((mx - x) ** 2 + (my - y) ** 2) ** 0.5
            if d < best:
                best, near = d, mon_label(token)
        g = grid(x, y, w['size'])
        return '%s (%s)' % (g, near) if near else g

    def _near_rig(self, w, x, y, limit):
        best = None
        for token, mx, my in w['mons']:
            if 'oil_rig' not in token:
                continue
            d = ((mx - x) ** 2 + (my - y) ** 2) ** 0.5
            if d < limit and (best is None or d < best[1]):
                best = (token, d)
        return best[0] if best else None

    async def _event(self, sid, emoji, text, say=True):
        self.feed.setdefault(sid, collections.deque(maxlen=30)).appendleft((int(time.time()), text))
        await self._send('%s %s' % (emoji, _esc(text)))
        if say and self.srvs().get(sid, {}).get('say', True):
            await self._say(sid, text)

    async def _team_diff(self, sid, w, team):
        cur = {}
        for m in _get(team, 'members') or []:
            k = str(_get(m, 'steam_id'))
            cur[k] = {'name': str(_get(m, 'name') or k)[:40], 'alive': bool(_get(m, 'is_alive', True)),
                      'online': bool(_get(m, 'is_online')), 'x': _float(_get(m, 'x')), 'y': _float(_get(m, 'y')),
                      'death': _int(_get(m, 'death_time'))}
        prev, w['team'] = w['team'], cur
        if prev is None:
            return
        for k, m in cur.items():
            p = prev.get(k)
            if not p:
                continue
            if (p['alive'] and not m['alive']) or m['death'] > p['death'] > 0:
                x, y = (m['x'], m['y']) if not m['alive'] else (p['x'], p['y'])
                place = self._where(w, x, y)
                w['death'] = {'name': m['name'], 'ts': time.time(), 'place': place}
                await self._event(sid, '💀', '%s погиб: %s' % (m['name'], place))

    async def _marker_diff(self, sid, w, markers):
        cur = {}
        for mk in markers or []:
            cur[_int(_get(mk, 'id'))] = {'type': _int(_get(mk, 'type')), 'x': _float(_get(mk, 'x')),
                                         'y': _float(_get(mk, 'y'))}
        prev, w['markers'] = w['markers'], cur
        w['now'] = cur
        if prev is None:
            return
        for mid, m in cur.items():
            if mid in prev:
                continue
            if m['type'] == M_CH47:
                rig = self._near_rig(w, m['x'], m['y'], RIG_CH47_M)
                if rig and time.time() - w['rigs'].get(rig, 0) > 600:
                    w['rigs'][rig] = time.time()
                    await self._event(sid, '🛢', 'Возможно, вызвали тяжёлых на «%s»: рядом появился Chinook' % mon_label(rig))
            elif m['type'] == M_CRATE:
                rig = self._near_rig(w, m['x'], m['y'], RIG_CRATE_M)
                if rig:
                    await self._event(sid, '📦', 'На «%s» появился заблокированный ящик (%s). Откроется примерно через 15 мин'
                                      % (mon_label(rig), grid(m['x'], m['y'], w['size'])))
        for mid, m in prev.items():
            if mid not in cur and m['type'] == M_CRATE:
                rig = self._near_rig(w, m['x'], m['y'], RIG_CRATE_M)
                if rig:
                    await self._event(sid, '✅', 'Ящик на «%s» залутали или он пропал (%s)'
                                      % (mon_label(rig), grid(m['x'], m['y'], w['size'])))

    # ---------------- командный чат ----------------
    def _chat_register(self, sid):
        det = self.details.get(sid)
        if sid in self.chat_regs or det is None or rp is None or not hasattr(rp, 'ChatEvent'):
            return

        async def on_chat(msg):
            await self._on_chat(sid, msg)

        try:
            rp.ChatEvent(det)(on_chat)
            self.chat_regs.add(sid)
        except Exception as e:
            self.log('чат через события недоступен, работает опрос: %s' % e)

    async def _chat_poll(self, sid, sock, w):
        msgs = await asyncio.wait_for(sock.get_team_chat(), 15)
        if is_err(msgs):
            return
        last = w['chat_t']
        for m in sorted(msgs or [], key=lambda x: _float(_get(x, 'time'))):
            t = _float(_get(m, 'time'))
            if t > last:
                w['chat_t'] = max(w['chat_t'], t)
                await self._on_chat(sid, m)

    async def _on_chat(self, sid, msg):
        inner = _get(msg, 'message')
        if not isinstance(inner, str) and inner is not None:   # ChatEventPayload: само сообщение лежит в .message
            msg, inner = inner, _get(inner, 'message')
        text = str(inner or '').strip()
        if not text.startswith(self.prefix) or not self.srvs().get(sid, {}).get('chat', True):
            return
        who = str(_get(msg, 'name') or '?')
        now = time.time()
        if now - self.cmd_last.get((sid, who), 0) < 1.2:
            return
        self.cmd_last[(sid, who)] = now
        try:
            reply = await self._command(sid, text[len(self.prefix):])
        except Exception as e:
            self.log('команда чата: %s' % e)
            reply = 'Не получилось выполнить команду.'
        if reply:
            await self._say(sid, reply)

    async def _say(self, sid, text):
        sock = self.socks.get(sid)
        fn = next((getattr(sock, n) for n in ('send_team_message', 'send_team_chat') if hasattr(sock, n)), None)
        if not fn:
            return
        for part in _chunks(text)[:4]:
            if part.startswith(self.prefix):
                part = '· ' + part  # ответ бота не должен выглядеть как команда
            try:
                await asyncio.wait_for(fn(part), 10)
            except Exception as e:
                self.log('чат: не отправлено: %s' % e)
                return
            await asyncio.sleep(0.6)

    def _find_switch(self, sid, q):
        sw = [d for d in self.devs().values() if d['server'] == sid and d['type'] == 1]
        q = q.strip().lower()
        for d in sw:
            if q == d['name'].lower() or q == d['entity']:
                return [d]
        return [d for d in sw if q and q in d['name'].lower()]

    async def _command(self, sid, line):
        parts = line.strip().split()
        cmd = CMD.get(parts[0].lower()) if parts else None
        args = parts[1:]
        w = self.world.get(sid, {})
        devs = [d for d in self.devs().values() if d['server'] == sid]
        now = time.time()
        if cmd == 'help' or cmd is None:
            return HELP
        if cmd == 'sw':
            if len(args) < 2 or args[-1].lower() not in ON + OFF:
                return 'Пример: %ssw лампа on' % self.prefix
            on = args[-1].lower() in ON
            found = self._find_switch(sid, ' '.join(args[:-1]))
            if not found:
                return 'Переключатель не найден.'
            if len(found) > 1:
                return 'Подходит несколько: ' + ', '.join(d['name'] for d in found[:5])
            try:
                await self._switch(found[0], on)
            except Exception as e:
                return 'Не вышло: %s' % e
            return '%s: %s' % (found[0]['name'], 'включён' if on else 'выключен')
        if cmd == 'upkeep':
            rows = []
            for d in devs:
                st = self.state.get(d['id'], {})
                if d.get('tc') and 'expiry' in st:
                    left = max(0, st['expiry'] - now) if st['expiry'] else 0
                    rows.append('%s: %s' % (d['name'], _hm(left) if left else 'закончился'))
            return ' | '.join(rows) or 'Шкафов в списке нет.'
        if cmd == 'alarms':
            rows = ['%s: %s' % (d['name'], 'СРАБОТАЛА' if self.state.get(d['id'], {}).get('value') else 'тихо')
                    for d in devs if d['type'] == 2]
            return ' | '.join(rows) or 'Сигнализаций в списке нет.'
        if cmd == 'status':
            sws = [d for d in devs if d['type'] == 1]
            on = sum(1 for d in sws if self.state.get(d['id'], {}).get('value'))
            al = sum(1 for d in devs if d['type'] == 2 and self.state.get(d['id'], {}).get('value'))
            ups = [max(0, self.state[d['id']]['expiry'] - now) for d in devs
                   if d.get('tc') and self.state.get(d['id'], {}).get('expiry')]
            team = w.get('team') or {}
            out = ['Включено: %d из %d' % (on, len(sws)), 'Сработало сигнализаций: %d' % al]
            if ups:
                out.append('Upkeep: ' + _hm(min(ups)))
            if team:
                out.append('Тима жива: %d из %d' % (sum(1 for m in team.values() if m['alive']), len(team)))
            return ' | '.join(out)
        if cmd == 'death':
            dd = w.get('death')
            return ('%s погиб %s: %s' % (dd['name'], _ago(now - dd['ts']), dd['place'])) if dd else \
                'С момента запуска бота смертей не было.'
        if cmd == 'team':
            team = w.get('team') or {}
            return ' | '.join('%s: %s' % (m['name'], ('жив' if m['online'] else 'жив, не в сети') if m['alive']
                                          else 'мёртв (%s)' % self._where(w, m['x'], m['y']))
                              for m in team.values()) or 'Нет данных о команде.'
        if cmd == 'events':
            names = {M_CARGO: 'Грузовой корабль', M_HELI: 'Вертолёт', M_CH47: 'Chinook'}
            rows = ['%s: %s' % (names[m['type']], grid(m['x'], m['y'], w.get('size', 0)))
                    for m in (w.get('now') or {}).values() if m['type'] in names]
            for m in (w.get('now') or {}).values():
                if m['type'] == M_CRATE:
                    rig = self._near_rig(w, m['x'], m['y'], RIG_CRATE_M)
                    if rig:
                        rows.append('Ящик на «%s»' % mon_label(rig))
            return ' | '.join(rows) or 'Сейчас ничего нет.'
        return HELP
