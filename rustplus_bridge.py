#!/usr/bin/env python3
"""Мост к Rust+ для Rust Tracker: Smart Switch, Smart Alarm, Storage Monitor и upkeep шкафа (TC).

Работает через библиотеку rustplus (pip install rustplus). Только локальный режим:
токены Rust+ лежат в data/db.json, и на публичном сайте их хранить нельзя.

Всё общение с игровым сервером идёт в отдельном потоке со своим asyncio-циклом,
а методы класса Bridge, которые зовёт сайт, обычные (не async) и потокобезопасные.
"""
import asyncio
import collections
import concurrent.futures
import ipaddress
import json
import os
import re
import socket
import threading
import time

try:
    import rustplus as rp
    IMPORT_ERR = ''
except Exception as _e:  # библиотеки нет или она не импортируется
    rp = None
    IMPORT_ERR = str(_e)

from rustplus_world import WorldMixin, _get, _int, is_err, reason, _esc, _hm

T_SWITCH, T_ALARM, T_STORAGE = 1, 2, 3
TYPE_NAME = {T_SWITCH: 'Переключатель', T_ALARM: 'Сигнализация', T_STORAGE: 'Монитор хранилища'}
MAX_SERVERS, MAX_DEVICES = 10, 60
# id предметов Rust, которые обычно лежат в шкафу (остальные показываются как «предмет #id»)
ITEM_NAMES = {-151838493: 'Дерево', -2099697608: 'Камень', 69511070: 'Металлические фрагменты',
              317398316: 'МВК (HQM)', -932201673: 'Лом (scrap)', -946369541: 'Низкосортное топливо',
              -858312878: 'Ткань'}


class RPError(Exception):
    """Ошибка, текст которой можно показать пользователю."""


class Bridge(WorldMixin):
    def __init__(self, db, lock, save, notify, data_dir, poll_sec=20, fcm_file=None, prefix='!', world_sec=5,
                 root=None, uid=None, crypto=None, public=False, limits=None, adds=None):
        """db, lock, save: хранилище сайта. notify(text): отправка в Telegram (блокирующая).
        Один мост = один пользователь. root: его раздел в базе (по умолчанию общий для локального режима),
        crypto: шифрование токенов (публичный режим), public: проверять адреса серверов на SSRF."""
        self.db, self.lock, self.save, self.notify = db, lock, save, notify
        self.uid, self.crypto, self.public = uid, crypto, public
        self.max_servers, self.max_devices = limits or (MAX_SERVERS, MAX_DEVICES)
        self.dead = False
        self._main_fut = None
        # когда добавляли серверы: защита от перебора адресов (общий для всех мостов пользователя, держит менеджер)
        self.adds = adds if adds is not None else collections.deque(maxlen=20)
        self.poll_sec = max(10, int(poll_sec))
        self.fcm_file = fcm_file or os.path.join(data_dir, 'rustplus.py.config.json')
        self.loop = None
        self.wake = None
        self.socks, self.details, self.det_key = {}, {}, {}
        self.state, self.srv_err, self.fails, self.next_try = {}, {}, {}, {}
        self.events = set()
        self.cross = {}              # sid -> (источник, время) для защиты от дублей сигнализации
        self.fcm_on = False
        self.fcm_status = 'не настроен'
        self._world_init_state(prefix, world_sec)
        with self.lock:
            self.root = root if root is not None else self.db.setdefault('rustplus', {})
            self.root.setdefault('servers', {})
            self.root.setdefault('devices', {})

    # ---------------- хранилище ----------------
    def srvs(self):
        return self.root['servers']

    def devs(self):
        return self.root['devices']

    def _tok(self, s):
        if 'token_enc' in s:
            try:
                return self.crypto.open(s['token_enc'], aad='%s|token|%s' % (self.uid, s['id']))
            except Exception:
                raise RPError('Не удалось расшифровать токен (ключ сайта изменился). Сопрягите сервер заново.')
        return str(s.get('token', ''))

    def _set_tok(self, s, token):
        if self.crypto:
            s['token_enc'] = self.crypto.seal(str(token), aad='%s|token|%s' % (self.uid, s['id']))
            s.pop('token', None)
        else:
            s['token'] = str(token)

    def log(self, msg):
        print('[Rust+] ' + msg, flush=True)

    # ---------------- запуск ----------------
    def start(self, loop=None):
        """loop: общий цикл asyncio (публичный режим, много пользователей). Без него мост запускает свой поток."""
        if rp is None:
            self.log('библиотека rustplus не установлена (pip install rustplus): вкладка Rust+ будет пустой')
            return
        started = threading.Event()
        if loop is not None:
            self.loop = loop
            self._main_fut = asyncio.run_coroutine_threadsafe(self._main(started), loop)
        else:
            def runner():
                self.loop = asyncio.new_event_loop()
                asyncio.set_event_loop(self.loop)
                self.loop.run_until_complete(self._main(started))

            threading.Thread(target=runner, daemon=True, name='rustplus').start()
        started.wait(5)
        self._start_fcm()

    def stop(self):
        """Останавливает мост пользователя: закрывает соединения и задачи (при удалении аккаунта)."""
        self.dead = True
        if self.loop:
            try:
                asyncio.run_coroutine_threadsafe(self._shutdown(), self.loop).result(20)
            except Exception:
                pass

    async def _shutdown(self):
        if self._main_fut:
            self._main_fut.cancel()
        for sid in list(self.wtasks):
            self._world_stop(sid)
        for sid in list(self.socks):
            await self._drop(sid)

    async def _main(self, started):
        self.wake = asyncio.Event()
        started.set()
        while True:
            try:
                await self._cycle()
            except Exception as e:  # цикл не должен умирать
                self.log('ошибка цикла: %s' % e)
            try:
                await asyncio.wait_for(self.wake.wait(), self.poll_sec)
            except asyncio.TimeoutError:
                pass
            self.wake.clear()

    def run(self, coro, timeout=40):
        if self.loop is None:
            coro.close()
            raise RPError('Rust+ не запущен: установите библиотеку командой pip install rustplus и перезапустите сайт.')
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        try:
            return fut.result(timeout)
        except concurrent.futures.TimeoutError:
            fut.cancel()
            raise RPError('Сервер Rust не ответил вовремя.')

    def refresh_now(self):
        if self.loop and self.wake:
            self.loop.call_soon_threadsafe(self.wake.set)

    # ---------------- подключение ----------------
    async def _connect(self, sid):
        s = self.srvs().get(sid)
        if not s:
            raise RPError('Сервер не найден.')
        token = self._tok(s)
        ip = await self._resolve(s['ip'])
        key = (ip, str(s['port']), str(s['steamId']), token)
        det = self.details.get(sid)
        if det is None or self.det_key.get(sid) != key:
            det = rp.ServerDetails(ip, str(s['port']), int(s['steamId']), int(token))
            self.details[sid], self.det_key[sid] = det, key
            self.events = {k for k in self.events if k[0] != sid}
            self.chat_regs.discard(sid)
        await self._drop(sid)
        sock = rp.RustSocket(det)
        try:
            await asyncio.wait_for(sock.connect(), 15)
            info = await asyncio.wait_for(sock.get_info(), 15)
        except asyncio.TimeoutError:
            await self._close(sock)
            raise RPError('Сервер не отвечает. Проверьте адрес и порт приложения (app.port, не игровой порт).')
        except Exception as e:
            await self._close(sock)
            raise RPError('Не удалось подключиться: %s' % e)
        if is_err(info):
            await self._close(sock)
            raise RPError('Сервер не принял подключение: %s' % reason(info))
        self.socks[sid] = sock
        self.fails[sid] = 0
        self.srv_err.pop(sid, None)
        name = _get(info, 'name')
        with self.lock:
            if name and not s.get('name'):
                s['name'] = str(name)[:80]
                self.save()
        self.log('подключён: %s' % (s.get('name') or sid))
        try:
            await self._world_start(sid, sock, info)
        except Exception as e:  # без мира остальное продолжает работать
            self.log('мир сервера не запущен: %s' % e)
        return sock

    async def _resolve(self, host):
        """Публичный сайт не должен ходить во внутреннюю сеть: проверяем IP и подключаемся именно к нему."""
        if not self.public:
            return host
        try:
            addrs = [str(ipaddress.ip_address(host))]
        except ValueError:
            try:
                infos = await asyncio.get_running_loop().getaddrinfo(host, None, family=socket.AF_INET,
                                                                     type=socket.SOCK_STREAM)
            except OSError:
                raise RPError('Адрес сервера не найден.')
            addrs = [i[4][0] for i in infos]
        if not addrs or not all(ipaddress.ip_address(a).is_global for a in addrs):
            raise RPError('Адреса из локальной сети и служебные адреса запрещены.')
        return addrs[0]

    async def _close(self, sock):
        try:
            await asyncio.wait_for(sock.disconnect(), 5)
        except Exception:
            pass

    async def _drop(self, sid):
        self._world_stop(sid)
        sock = self.socks.pop(sid, None)
        if sock:
            await self._close(sock)

    async def _ensure(self, sid):
        return self.socks.get(sid) or await self._connect(sid)

    # ---------------- цикл опроса ----------------
    async def _cycle(self):
        sids = list(self.srvs())
        for sid in [k for k in self.socks if k not in self.srvs()]:
            await self._drop(sid)
        await asyncio.gather(*(self._cycle_server(sid) for sid in sids), return_exceptions=True)

    async def _cycle_server(self, sid):
        if sid not in self.socks:
            if time.time() < self.next_try.get(sid, 0):
                return
            try:
                await self._connect(sid)
            except Exception as e:
                n = self.fails[sid] = self.fails.get(sid, 0) + 1
                self.next_try[sid] = time.time() + min(300, 30 * n)
                self.srv_err[sid] = str(e)
                return
        for d in [d for d in list(self.devs().values()) if d['server'] == sid]:
            self._register_event(sid, d)
            ok = await self._refresh(d['id'])
            self.fails[sid] = 0 if ok else self.fails.get(sid, 0) + 1
            if self.fails[sid] >= 3:  # соединение, видимо, умерло: пересоздадим в следующем цикле
                self.srv_err[sid] = 'Соединение потеряно, переподключаюсь…'
                await self._drop(sid)
                self.next_try[sid] = 0
                return
            await asyncio.sleep(0.35)  # у Rust+ есть лимит запросов в секунду

    # ---------------- устройства ----------------
    def _register_event(self, sid, d):
        key = (sid, d['entity'])
        if key in self.events or sid not in self.details or not hasattr(rp, 'EntityEvent'):
            return
        did = d['id']

        async def on_event(event):
            if d['type'] == T_STORAGE:
                await self._refresh(did)
            else:
                await self._apply_value(did, _get(event, 'value'), live=True)

        try:
            rp.EntityEvent(self.details[sid], int(d['entity']))(on_event)
            self.events.add(key)
        except Exception as e:  # без событий всё равно работает опрос
            self.log('события устройства %s недоступны, работает опрос: %s' % (d['entity'], e))
            self.events.add(key)

    async def _refresh(self, did):
        d = self.devs().get(did)
        sock = d and self.socks.get(d['server'])
        if not sock:
            return False
        st = self.state.setdefault(did, {})
        try:
            info = await asyncio.wait_for(sock.get_entity_info(int(d['entity'])), 15)
        except Exception as e:
            st['err'] = str(e)
            return False
        if is_err(info):
            st['err'] = reason(info)
            return False
        t = _int(_get(info, 'type'))
        with self.lock:
            if t in TYPE_NAME and d['type'] != t:
                d['type'] = t
                self.save()
        if d['type'] == T_STORAGE:
            await self._apply_storage(d, st, info)
        else:
            await self._apply_value(did, _get(info, 'value'), live=False)
        return True

    async def _apply_value(self, did, value, live):
        d = self.devs().get(did)
        if d is None or value is None:
            return
        st = self.state.setdefault(did, {})
        old, new = st.get('value'), bool(value)
        st.update(value=new, ts=int(time.time()), err=None)
        if d['type'] != T_ALARM or not new or old is True or not d.get('alert', True):
            return
        if old is None and not live:
            return  # первый опрос после запуска: это не срабатывание
        await self._alarm(d, 'event')

    async def _alarm(self, d, source):
        if not self._gate(d['server'], source):
            return
        sname = self.srvs().get(d['server'], {}).get('name') or d['server']
        await self._send('🚨 <b>Сигнализация «%s» сработала</b>\nСервер: %s' % (_esc(d['name']), _esc(sname)))
        if self.srvs().get(d['server'], {}).get('say', True):
            await self._say(d['server'], 'Сигнализация «%s» сработала' % d['name'])

    def _gate(self, sid, source):
        """Не слать дубль, если то же срабатывание уже пришло другим путём (событие или FCM)."""
        src, t = self.cross.get(sid, (None, 0))
        if src and src != source and time.time() - t < 20:
            return False
        self.cross[sid] = (source, time.time())
        return True

    async def _apply_storage(self, d, st, info):
        expiry = _int(_get(info, 'protection_expiry'))
        has = bool(_get(info, 'has_protection')) or expiry > 0
        items = {}
        for it in _get(info, 'items') or []:
            iid, q = _int(_get(it, 'item_id')), _int(_get(it, 'quantity'))
            bp = bool(_get(it, 'item_is_blueprint'))
            k = (iid, bp)
            items[k] = items.get(k, 0) + q
        rows = [{'id': k[0], 'name': ITEM_NAMES.get(k[0], 'предмет #%d' % k[0]) + (' (чертёж)' if k[1] else ''),
                 'qty': q} for k, q in items.items()]
        rows.sort(key=lambda r: -r['qty'])
        st.update(items=rows[:60], expiry=expiry, cap=_int(_get(info, 'capacity')) or None,
                  ts=int(time.time()), err=None)
        with self.lock:
            if has and not d.get('tc'):
                d['tc'] = True
                self.save()
        if not d.get('tc') or not d.get('alert', True):
            return
        left = max(0, expiry - time.time()) if expiry else 0
        thr = float(d.get('upkeepH', 12)) * 3600
        if left <= thr and not d.get('warned'):
            with self.lock:
                d['warned'] = True
                self.save()
            sname = self.srvs().get(d['server'], {}).get('name') or d['server']
            txt = ('🏚 <b>Шкаф «%s»: upkeep закончился</b>' % _esc(d['name'])) if left <= 0 else \
                  ('🏚 <b>Шкаф «%s»: upkeep на %s</b>' % (_esc(d['name']), _hm(left)))
            await self._send(txt + '\nСервер: ' + _esc(sname))
        elif left > thr and d.get('warned'):
            with self.lock:
                d['warned'] = False
                self.save()

    async def _send(self, text):
        if self.dead:
            return
        try:
            await asyncio.get_running_loop().run_in_executor(None, self.notify, text)
        except Exception as e:
            self.log('Telegram: %s' % e)

    # ---------------- методы для сайта ----------------
    def snapshot(self):
        now = time.time()
        with self.lock:
            servers = []
            for sid, s in self.srvs().items():
                servers.append({'id': sid, 'name': s.get('name') or sid, 'addr': sid,
                                'chat': s.get('chat', True), 'say': s.get('say', True), 'prefix': self.prefix,
                                'map': self.world.get(sid, {}).get('map_msg'),
                                'feed': [{'ts': t, 'text': x} for t, x in list(self.feed.get(sid, []))[:10]],
                                'connected': sid in self.socks and not self.fails.get(sid),
                                'error': self.srv_err.get(sid)})
            devices = []
            for did, d in self.devs().items():
                st = self.state.get(did, {})
                exp = st.get('expiry')
                devices.append({
                    'id': did, 'server': d['server'], 'entity': d['entity'], 'name': d['name'], 'type': d['type'],
                    'alert': d.get('alert', True), 'upkeepH': d.get('upkeepH', 12), 'tc': bool(d.get('tc')),
                    'value': st.get('value'), 'ts': st.get('ts'), 'err': st.get('err'),
                    'items': st.get('items'), 'cap': st.get('cap'),
                    'left': max(0, int(exp - now)) if exp else (0 if d.get('tc') and 'expiry' in st else None)})
            return {'lib': rp is not None, 'libError': IMPORT_ERR, 'fcm': self.fcm_status, 'fcmOn': self.fcm_on,
                    'fcmFile': os.path.basename(self.fcm_file), 'pollSec': self.poll_sec,
                    'where': 'server' if self.public else 'local',
                    'servers': servers, 'devices': devices}

    def _upsert_server(self, ip, port, steam, token, name=''):
        sid = '%s:%s' % (ip, port)
        with self.lock:
            s = self.srvs().get(sid)
            created = s is None
            if created:
                if len(self.srvs()) >= self.max_servers:
                    raise RPError('Слишком много серверов (максимум %d).' % self.max_servers)
                s = self.srvs()[sid] = {'id': sid, 'ip': ip, 'port': port, 'added': int(time.time()),
                                        'chat': True, 'say': True}
            s.update(steamId=str(steam))
            self._set_tok(s, token)
            if name:
                s['name'] = str(name)[:80]
            self.save()
        return sid, created

    def add_server(self, ip, port, steam, token, name=''):
        ip, port, steam, token = str(ip or '').strip(), str(port or '').strip(), str(steam or '').strip(), str(token or '').strip()
        if not re.fullmatch(r'[A-Za-z0-9.\-]{1,253}', ip):
            raise RPError('Неверный адрес сервера.')
        if not (port.isdigit() and 1 <= int(port) <= 65535):
            raise RPError('Неверный порт. Нужен порт приложения (app.port).')
        if not re.fullmatch(r'\d{17}', steam):
            raise RPError('SteamID64 состоит из 17 цифр.')
        if not re.fullmatch(r'-?\d{1,12}', token):
            raise RPError('playerToken это целое число, возможно со знаком минус.')
        if self.public:
            t = time.time()
            if len([x for x in self.adds if t - x < 3600]) >= 8:
                raise RPError('Слишком много попыток добавить сервер. Подождите час.')
            self.adds.append(t)
        sid, created = self._upsert_server(ip, int(port), steam, token, name)
        try:
            self.run(self._connect(sid), 45)
        except RPError:
            if created:
                with self.lock:
                    self.srvs().pop(sid, None)
                    self.save()
            raise
        self.refresh_now()
        return sid

    def remove_server(self, sid):
        with self.lock:
            if sid not in self.srvs():
                raise RPError('Сервер не найден.')
            self.srvs().pop(sid)
            for did in [k for k, d in self.devs().items() if d['server'] == sid]:
                self.devs().pop(did)
                self.state.pop(did, None)
            self.details.pop(sid, None)
            self.det_key.pop(sid, None)
            self.events = {k for k in self.events if k[0] != sid}
            self.chat_regs.discard(sid)
            self.world.pop(sid, None)
            self.feed.pop(sid, None)
            self.save()
        if self.loop:
            self.run(self._drop(sid), 15)

    def set_server(self, sid, chat=None, say=None):
        with self.lock:
            s = self.srvs().get(sid)
            if not s:
                raise RPError('Сервер не найден.')
            if chat is not None:
                s['chat'] = bool(chat)
            if say is not None:
                s['say'] = bool(say)
            self.save()

    def add_device(self, sid, entity, name=''):
        entity = str(entity or '').strip()
        if sid not in self.srvs():
            raise RPError('Сначала добавьте сервер.')
        if not re.fullmatch(r'\d{1,12}', entity):
            raise RPError('ID устройства это число.')
        did = '%s/%s' % (sid, entity)
        if did in self.devs():
            raise RPError('Это устройство уже добавлено.')
        if len(self.devs()) >= self.max_devices:
            raise RPError('Слишком много устройств (максимум %d).' % self.max_devices)
        t = self.run(self._probe(sid, entity), 45)
        self._store_device(sid, entity, t, name)
        self.refresh_now()
        return did

    async def _probe(self, sid, entity):
        sock = await self._ensure(sid)
        try:
            info = await asyncio.wait_for(sock.get_entity_info(int(entity)), 15)
        except asyncio.TimeoutError:
            raise RPError('Сервер не ответил.')
        if is_err(info):
            raise RPError('Устройство не найдено или не сопряжено с вашим аккаунтом: %s' % reason(info))
        t = _int(_get(info, 'type'))
        if t not in TYPE_NAME:
            raise RPError('Это не переключатель, не сигнализация и не монитор хранилища.')
        return t

    def _store_device(self, sid, entity, t, name=''):
        did = '%s/%s' % (sid, entity)
        with self.lock:
            self.devs()[did] = {'id': did, 'server': sid, 'entity': str(entity), 'type': t,
                                'name': (str(name).strip()[:60] or '%s %s' % (TYPE_NAME[t], entity)),
                                'alert': True, 'upkeepH': 12, 'added': int(time.time())}
            self.save()
        return did

    def remove_device(self, did):
        with self.lock:
            if self.devs().pop(did, None) is None:
                raise RPError('Устройство не найдено.')
            self.state.pop(did, None)
            self.save()

    def set_device(self, did, name=None, alert=None, upkeep_h=None):
        with self.lock:
            d = self.devs().get(did)
            if not d:
                raise RPError('Устройство не найдено.')
            if name is not None:
                d['name'] = str(name).strip()[:60] or d['name']
            if alert is not None:
                d['alert'] = bool(alert)
            if upkeep_h is not None:
                try:
                    d['upkeepH'] = min(720.0, max(0.5, float(upkeep_h)))
                except (TypeError, ValueError):
                    raise RPError('Порог upkeep это число часов.')
                d['warned'] = False
            self.save()

    def switch(self, did, on):
        d = self.devs().get(did)
        if not d:
            raise RPError('Устройство не найдено.')
        if d['type'] != T_SWITCH:
            raise RPError('Это не переключатель.')
        return self.run(self._switch(d, bool(on)), 30)

    async def _switch(self, d, on):
        sock = await self._ensure(d['server'])
        names = ('turn_on_smart_switch', 'turn_on_switch') if on else ('turn_off_smart_switch', 'turn_off_switch')
        fn = next((getattr(sock, n) for n in names if hasattr(sock, n)), None)
        if fn is None:
            raise RPError('Эта версия библиотеки rustplus не умеет управлять переключателями. Обновите: pip install -U rustplus')
        try:
            r = await asyncio.wait_for(fn(int(d['entity'])), 15)
        except asyncio.TimeoutError:
            raise RPError('Сервер не ответил.')
        if type(r).__name__ == 'RustError':
            raise RPError('Сервер отклонил команду: %s' % reason(r))
        await self._apply_value(d['id'], on, live=False)
        await self._refresh(d['id'])
        return self.state.get(d['id'], {}).get('value')

    # ---------------- FCM: сопряжение кнопкой «Pair» в игре и уведомления ----------------
    def _fcm_aad(self):
        return '%s|fcm' % self.uid

    def _load_fcm(self):
        """Данные FCM: из базы (зашифрованы, публичный режим) или из файла (локальный). None и причина в статусе."""
        if self.crypto:
            enc = self.root.get('fcm_enc')
            if not enc:
                self.fcm_status = 'не настроен'
                return None
            try:
                return json.loads(self.crypto.open(enc, aad=self._fcm_aad()))
            except Exception:
                self.fcm_status = 'не удалось расшифровать, вставьте данные заново'
                return None
        if not os.path.exists(self.fcm_file):
            self.fcm_status = 'нет файла ' + os.path.basename(self.fcm_file)
            return None
        try:
            with open(self.fcm_file, encoding='utf-8') as f:
                return json.load(f)
        except (OSError, ValueError) as e:
            self.fcm_status = 'файл не читается: %s' % e
            return None

    def _start_fcm(self):
        if not hasattr(rp, 'FCMListener'):
            self.fcm_status = 'эта версия rustplus без FCMListener'
            return
        details = self._load_fcm()
        if details is None:
            return
        bridge = self

        class Listener(rp.FCMListener):
            def on_notification(self, obj, notification, data_message):
                try:
                    bridge.on_fcm(notification, data_message)
                except Exception as e:
                    bridge.log('FCM: не удалось разобрать уведомление: %s' % e)

        def go():
            try:
                Listener(details).start()
            except Exception as e:
                self.fcm_on = False
                self.fcm_status = 'ошибка: %s' % e
                self.log('FCM остановился: %s' % e)

        threading.Thread(target=go, daemon=True, name='rustplus-fcm').start()
        self.fcm_on, self.fcm_status = True, 'слушает'

    def save_fcm(self, text):
        """Сохраняет FCM-данные, вставленные на сайте, и запускает приём уведомлений Pair."""
        if rp is None:
            raise RPError('Сначала установите библиотеку: pip install rustplus')
        try:
            d = json.loads(str(text or '').strip())
        except ValueError:
            raise RPError('Это не JSON. Скопируйте содержимое целиком, от первой { до последней }.')
        if not isinstance(d, dict) or not d:
            raise RPError('Нужен JSON-объект с данными FCM.')
        raw = json.dumps(d, ensure_ascii=False, indent=2)
        if len(raw) > 60000:
            raise RPError('Слишком большой файл.')
        if self.crypto:
            with self.lock:
                self.root['fcm_enc'] = self.crypto.seal(raw, aad=self._fcm_aad())
                self.save()
        else:
            os.makedirs(os.path.dirname(self.fcm_file) or '.', exist_ok=True)
            fd = os.open(self.fcm_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as f:
                f.write(raw)
        if self.fcm_on:
            self.fcm_status = 'данные сохранены, применятся после перезапуска сайта'
            return 'restart'
        self._start_fcm()
        if not self.fcm_on:
            raise RPError('Данные сохранены, но приём уведомлений не запустился: ' + self.fcm_status)
        return 'started'

    def remove_fcm(self):
        if self.crypto:
            with self.lock:
                self.root.pop('fcm_enc', None)
                self.save()
        else:
            try:
                os.remove(self.fcm_file)
            except FileNotFoundError:
                pass
        self.fcm_status = 'данные удалены, приём остановится после перезапуска сайта' if self.fcm_on else 'не настроен'

    @staticmethod
    def fcm_fields(*objs):
        """Достаёт channelId, title, message, body из уведомления, какой бы формы оно ни пришло."""
        want = ('channelId', 'title', 'message', 'body')
        out = {}

        def walk(o, depth=0):
            if depth > 5:
                return
            if isinstance(o, dict):
                if 'key' in o and 'value' in o and o['key'] in want:
                    out.setdefault(o['key'], o['value'])
                for k, v in o.items():
                    if k in want and isinstance(v, (str, dict)):
                        out.setdefault(k, v)
                    elif isinstance(v, (dict, list)):
                        walk(v, depth + 1)
            elif isinstance(o, list):
                for it in o:
                    walk(it, depth + 1)

        for o in objs:
            walk(o)
        return out

    def on_fcm(self, notification, data_message):
        if self.dead:
            return
        f = self.fcm_fields(notification, data_message)
        channel = f.get('channelId', '')
        raw = f.get('body')
        try:
            body = json.loads(raw) if isinstance(raw, str) else (raw or {})
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        ip, port = str(body.get('ip', '')), str(body.get('port', ''))
        steam, token = str(body.get('playerId', '')), str(body.get('playerToken', ''))
        self.log('FCM: канал «%s», ключи тела: %s' % (channel or '?', ', '.join(sorted(body)) or '—'))
        if not channel:  # формат уведомления неожиданный: покажем только названия полей, без значений
            names = lambda o: ', '.join(sorted(map(str, o))) if isinstance(o, dict) else type(o).__name__
            self.log('FCM: структура notification: %s; data_message: %s' % (names(notification), names(data_message)))
        sid = '%s:%s' % (ip, port) if ip and port else None
        creds = re.fullmatch(r'[A-Za-z0-9.\-]{1,253}', ip) and port.isdigit() and \
            re.fullmatch(r'\d{17}', steam) and re.fullmatch(r'-?\d{1,12}', token)
        if channel == 'alarm':
            if sid and not self._gate(sid, 'fcm'):
                return
            text = ' — '.join(x for x in (f.get('title'), f.get('message')) if x) or 'Сигнализация сработала'
            self.notify('🚨 <b>%s</b>' % _esc(text))
            return
        if channel != 'pairing' or not creds:
            return
        is_dev = 'entityId' in body
        try:
            sid, created = self._upsert_server(ip, int(port), steam, token, '' if is_dev else str(body.get('name', '')))
        except RPError as e:   # например, достигнут лимит серверов: скажем об этом, а не промолчим
            self.notify('⚠️ Rust+: не удалось добавить сервер из Pair. %s' % _esc(e))
            return
        if is_dev:
            ent, t = str(body.get('entityId', '')), _int(body.get('entityType'))
            if re.fullmatch(r'\d{1,12}', ent) and t in TYPE_NAME and '%s/%s' % (sid, ent) not in self.devs():
                if len(self.devs()) >= self.max_devices:
                    self.notify('⚠️ Rust+: не удалось добавить устройство из Pair. Слишком много устройств (максимум %d).'
                                % self.max_devices)
                    return
                self._store_device(sid, ent, t, str(body.get('entityName', '')))
                self.notify('➕ Rust+: добавлено устройство «%s» (%s)' % (
                    _esc(body.get('entityName') or TYPE_NAME[t]), TYPE_NAME[t].lower()))
        elif created:
            self.notify('➕ Rust+: добавлен сервер %s' % _esc(body.get('name') or sid))
        self.refresh_now()

