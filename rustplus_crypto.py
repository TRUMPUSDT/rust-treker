#!/usr/bin/env python3
"""Шифрование токенов Rust+ в базе сайта (только стандартная библиотека).

Схема: ключи шифрования и проверки выводятся из RUSTPLUS_KEY через HMAC-SHA256 с разными метками.
Поток ключа: HMAC-SHA256(enc_key, nonce || счётчик), то есть шифр на основе PRF в режиме счётчика.
Целостность: encrypt-then-MAC, HMAC-SHA256 по версии, nonce, привязке (aad) и шифртексту.
Привязка aad (id пользователя и назначение) не даёт переложить шифртекст другому пользователю.
Формат: «v1:» + base64url(nonce[16] + шифртекст + тег[32]).
"""
import base64
import hashlib
import hmac
import os


class CryptoError(Exception):
    pass


class Box:
    PREFIX = 'v1:'

    def __init__(self, secret):
        secret = str(secret or '')
        if len(secret) < 32:
            raise CryptoError('Ключ RUSTPLUS_KEY должен быть не короче 32 символов.')
        root = hashlib.sha256(secret.encode('utf-8')).digest()
        self.enc = hmac.new(root, b'rustplus-enc', hashlib.sha256).digest()
        self.mac = hmac.new(root, b'rustplus-mac', hashlib.sha256).digest()

    def _stream(self, nonce, n):
        out, i = bytearray(), 0
        while len(out) < n:
            out += hmac.new(self.enc, nonce + i.to_bytes(8, 'big'), hashlib.sha256).digest()
            i += 1
        return bytes(out[:n])

    def _tag(self, nonce, aad, ct):
        a = aad.encode('utf-8')
        msg = b'v1' + nonce + len(a).to_bytes(4, 'big') + a + ct
        return hmac.new(self.mac, msg, hashlib.sha256).digest()

    def seal(self, text, aad=''):
        data = str(text).encode('utf-8')
        nonce = os.urandom(16)
        ct = bytes(x ^ y for x, y in zip(data, self._stream(nonce, len(data))))
        return self.PREFIX + base64.urlsafe_b64encode(nonce + ct + self._tag(nonce, aad, ct)).decode('ascii')

    def open(self, token, aad=''):
        if not isinstance(token, str) or not token.startswith(self.PREFIX):
            raise CryptoError('Неизвестный формат данных.')
        try:
            raw = base64.urlsafe_b64decode(token[len(self.PREFIX):].encode('ascii'))
        except Exception:
            raise CryptoError('Повреждённые данные.')
        if len(raw) < 48:
            raise CryptoError('Повреждённые данные.')
        nonce, ct, tag = raw[:16], raw[16:-32], raw[-32:]
        if not hmac.compare_digest(tag, self._tag(nonce, aad, ct)):
            raise CryptoError('Не удалось расшифровать: ключ изменился или данные повреждены.')
        return bytes(x ^ y for x, y in zip(ct, self._stream(nonce, len(ct)))).decode('utf-8')
