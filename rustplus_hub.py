#!/usr/bin/env python3
"""Rust+ для всех пользователей публичного сайта: у каждого свой мост, данные и Telegram.

Все мосты работают в одном общем цикле asyncio (один поток на весь сайт).
Токены и данные FCM лежат в db['rustplus_u'][steamid] в зашифрованном виде (ключ RUSTPLUS_KEY).
"""
import asyncio
import collections
import threading

import rustplus_bridge as rb
from rustplus_crypto import Box


class Hub:
    def __init__(self, db, lock, save, notify, data_dir, key, poll_sec=20, prefix='!', max_users=20,
                 limits=(3, 30), world_sec=5):
        """notify(uid, text): отправка сообщения этому пользователю (блокирующая)."""
        self.db, self.lock, self.save, self.notify = db, lock, save, notify
        self.data_dir, self.poll_sec, self.prefix = data_dir, poll_sec, prefix
        self.max_users, self.limits, self.world_sec = max_users, limits, world_sec
        self.crypto = Box(key)
        self.bridges = {}
        self.adds = {}               # uid -> времена попыток добавить сервер (переживает пересоздание моста)
        self.mk = threading.Lock()   # создание мостов: по одному
        self.loop = None
        with self.lock:
            self.db.setdefault('rustplus_u', {})

    # ---------------- запуск ----------------
    def start(self):
        if rb.rp is None:
            print('[Rust+] библиотека rustplus не установлена (pip install rustplus)', flush=True)
            return
        ready = threading.Event()

        def runner():
            self.loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self.loop)
            self.loop.call_soon(ready.set)
            self.loop.run_forever()

        threading.Thread(target=runner, daemon=True, name='rustplus-hub').start()
        ready.wait(5)
        with self.lock:
            users = [u for u, r in self.db['rustplus_u'].items() if r.get('servers') or r.get('fcm_enc')]
        for uid in users[:self.max_users]:
            self._make(uid)
        print('[Rust+] публичный режим: пользователей с данными %d' % len(self.bridges), flush=True)

    def _make(self, uid):
        with self.lock:
            root = self.db['rustplus_u'].setdefault(uid, {})
        b = rb.Bridge(self.db, self.lock, self.save, lambda text, u=uid: self.notify(u, text), self.data_dir,
                      self.poll_sec, None, self.prefix, self.world_sec, root=root, uid=uid, crypto=self.crypto,
                      public=True, limits=self.limits,
                      adds=self.adds.setdefault(uid, collections.deque(maxlen=20)))
        self.bridges[uid] = b
        b.start(self.loop)
        return b

    # ---------------- доступ ----------------
    def available(self):
        return self.loop is not None

    def bridge(self, uid, create=False):
        b = self.bridges.get(uid)
        if b or not create:
            return b
        if self.loop is None:
            raise rb.RPError('Rust+ не запущен: на сервере не установлена библиотека rustplus.')
        with self.mk:
            b = self.bridges.get(uid)
            if b:
                return b
            if len(self.bridges) >= self.max_users:
                raise rb.RPError('Rust+ сейчас подключили максимум пользователей (%d). Попробуйте позже.' % self.max_users)
            return self._make(uid)

    def snapshot(self, uid):
        b = self.bridges.get(uid)
        if b:
            return b.snapshot()
        return {'lib': rb.rp is not None, 'libError': rb.IMPORT_ERR, 'fcm': 'не настроен', 'fcmOn': False,
                'fcmFile': '', 'pollSec': self.poll_sec, 'where': 'server', 'servers': [], 'devices': []}

    def release_if_empty(self, uid):
        """Освобождает место, если у пользователя нет ни серверов, ни данных FCM."""
        b = self.bridges.get(uid)
        if not b:
            return
        with self.lock:
            empty = not b.root.get('servers') and not b.root.get('fcm_enc')
        if empty:
            with self.mk:
                if self.bridges.get(uid) is b:
                    self.bridges.pop(uid, None)
            b.stop()
            with self.lock:
                self.db['rustplus_u'].pop(uid, None)
                self.save()

    # ---------------- удаление ----------------
    def purge(self, uid):
        """Удаляет всё о пользователе: соединения, серверы, устройства и данные FCM."""
        b = self.bridges.pop(uid, None)
        if b:
            b.stop()
        with self.lock:
            self.db['rustplus_u'].pop(uid, None)
            self.save()
