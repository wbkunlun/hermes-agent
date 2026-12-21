"""WeCom media mixin: inbound attachment caching; outbound chunked ``aibot_upload_media_*`` upload then
native send (image/video/voice/file)."""

from __future__ import annotations

import base64
import hashlib
import logging
import mimetypes
import os
import re
import uuid
from pathlib import Path
from typing import Any, Optional
from urllib.parse import unquote, urlparse

from agent.i18n import get_language, t
from gateway.platforms.base import SendResult, cache_document_from_bytes_async, cache_image_from_bytes_async

# fork resync 2026-12-03: upstream deleted the platform.wecom.* rows from locales/*.yaml when it
# moved WeCom to labs — this fork keeps the plugin in-tree, so the media verdicts carry their own
# bilingual fallback. t() still wins (a user locale pack/overlay may override); the tables below
# are the fork-HEAD bundled English texts and the original Chinese shipped before i18n.
_MEDIA_I18N_EN = {
    "platform.wecom.media.kind_image": "Image",
    "platform.wecom.media.kind_video": "Video",
    "platform.wecom.media.kind_voice": "Voice message",
    "platform.wecom.media.file_too_large": "File size {size_mb}MB exceeds WeCom's 20MB limit and cannot be sent. Try compressing the file or reducing its size.",
    "platform.wecom.media.voice_format_downgraded": "Voice format {content_type} is not supported (WeCom only accepts AMR); sent as a file instead.",
    "platform.wecom.media.size_downgraded": "{label} size {size_mb}MB exceeds the {cap} limit; sent as a file instead.",
}
_MEDIA_I18N_ZH = {
    "platform.wecom.media.kind_image": "图片",
    "platform.wecom.media.kind_video": "视频",
    "platform.wecom.media.kind_voice": "语音",
    "platform.wecom.media.file_too_large": "文件大小 {size_mb}MB 超过了企业微信允许的最大限制 20MB，无法发送。请尝试压缩文件或减小文件大小。",
    "platform.wecom.media.voice_format_downgraded": "语音格式 {content_type} 不支持，企微仅支持 AMR 格式，已转为文件格式发送",
    "platform.wecom.media.size_downgraded": "{label}大小 {size_mb}MB 超过 {cap} 限制，已转为文件格式发送",
}


def _t(key: str, **kwargs) -> str:
    """``t()`` with the fork's in-plugin fallback when the bundled catalog misses the key."""
    text = t(key, **kwargs)
    if text != key:
        return text
    table = _MEDIA_I18N_ZH if (get_language() or "").startswith("zh") else _MEDIA_I18N_EN
    value = table.get(key, key)
    try:
        return value.format(**kwargs) if kwargs else value
    except (KeyError, IndexError, ValueError):
        return value


logger = logging.getLogger("plugins.platforms.wecom.adapter")

APP_CMD_SEND = "aibot_send_msg"
APP_CMD_UPLOAD_MEDIA_INIT = "aibot_upload_media_init"
APP_CMD_UPLOAD_MEDIA_CHUNK = "aibot_upload_media_chunk"
APP_CMD_UPLOAD_MEDIA_FINISH = "aibot_upload_media_finish"

IMAGE_MAX_BYTES = 10 * 1024 * 1024
VIDEO_MAX_BYTES = 10 * 1024 * 1024
VOICE_MAX_BYTES = 2 * 1024 * 1024
FILE_MAX_BYTES = 20 * 1024 * 1024
ABSOLUTE_MAX_BYTES = FILE_MAX_BYTES
UPLOAD_CHUNK_SIZE = 512 * 1024
MAX_UPLOAD_CHUNKS = 100
VOICE_SUPPORTED_MIMES = {"audio/amr"}
# 12-byte cache prefix + "_" leaves room under the 255-byte filesystem name limit
_MAX_FILENAME_BYTES = 200

_IMAGE_MAGIC = ((b"\x89PNG\r\n\x1a\n", ".png"), (b"\xff\xd8\xff", ".jpg"), ((b"GIF87a", b"GIF89a"), ".gif"))
_MIME_PREFIX_KINDS = (("image/", "image"), ("video/", "video"), ("audio/", "voice"))
# type -> (max bytes, catalog key of the kind label, human cap) for the "downgrade to file" notice;
# the label resolves through ``t()`` at verdict time. Notices shipped in Chinese before i18n
# (zh.yaml keeps that text).
_TYPE_LIMITS = {"image": (IMAGE_MAX_BYTES, "platform.wecom.media.kind_image", "10MB"),
                "video": (VIDEO_MAX_BYTES, "platform.wecom.media.kind_video", "10MB"),
                "voice": (VOICE_MAX_BYTES, "platform.wecom.media.kind_voice", "2MB")}


def _size_verdict(final_type: str, *, reject: Optional[str] = None, downgrade: Optional[str] = None) -> dict[str, Any]:
    return {"final_type": final_type, "rejected": reject is not None, "reject_reason": reject, "downgraded": downgrade is not None, "downgrade_note": downgrade}


def _dict_at(container: dict[str, Any], key: str) -> dict[str, Any]:
    return container.get(key) if isinstance(container.get(key), dict) else {}


def _media_body(media_type: str, media_id: str) -> dict[str, Any]:
    return {"msgtype": media_type, media_type: {"media_id": media_id}}


class WeComMediaMixin:
    """Media helpers mixed into WeComAdapter (uses its transport, req_id cache and stream registry)."""

    async def _extract_media(self, body: dict[str, Any]) -> tuple[list[str], list[str]]:
        refs: list[tuple[str, dict[str, Any]]] = []
        msgtype = str(body.get("msgtype") or "").lower()

        def _ref(kind: str, container: dict[str, Any]) -> bool:
            found = isinstance(container.get(kind), dict)
            if found:
                refs.append((kind, container[kind]))
            return found

        if msgtype == "mixed":
            mixed = _dict_at(body, "mixed")
            for item in mixed.get("msg_item") if isinstance(mixed.get("msg_item"), list) else []:
                if isinstance(item, dict) and str(item.get("msgtype") or "").lower() == "image":
                    _ref("image", item)
        else:
            _ref("image", body)
            if msgtype == "file":
                _ref("file", body)
            # fork: inbound video (DM-only per WeCom docs) — same download/decrypt
            # pipeline as files, capped at VIDEO_MAX_BYTES (10MB).
            if msgtype == "video" and isinstance(body.get("video"), dict):
                _ref("video", body)
            if msgtype == "appmsg" and isinstance(body.get("appmsg"), dict):  # AI Bot attachments (PDF/Word/Excel)
                _ref("file", body["appmsg"]) or _ref("image", body["appmsg"])
        quote = _dict_at(body, "quote")
        quote_type = str(quote.get("msgtype") or "").lower()
        if quote_type in ("image", "file"):
            _ref(quote_type, quote)
        # fork: one unreadable attachment must not abort _on_message — the exception then escapes
        # into the WS receive loop and closes the connection, losing the whole message.
        cached = []
        for kind, ref in refs:
            try:
                c = await self._cache_media(kind, ref)
            except Exception as exc:
                logger.warning("[Wecom] Failed to cache inbound %s attachment; message kept without it: %s", kind, exc)
                continue
            if c:
                cached.append(c)
        return [c[0] for c in cached], [c[1] for c in cached]

    async def _cache_media(self, kind: str, media: dict[str, Any]) -> Optional[tuple[str, str]]:
        """Cache an inbound image/file reference (inline base64 or URL) to local storage."""
        if media.get("base64"):
            try:
                raw = self._decode_base64(media["base64"])
            except Exception as exc:
                logger.debug("[%s] Failed to decode %s base64 media: %s", self.name, kind, exc)
                return None
            filename = self._bounded_filename(str(media.get("filename") or media.get("name") or "wecom_file"))
            return await self._store_media(kind, raw, self._detect_image_ext(raw), "", filename, mimetypes.guess_type(filename)[0] or "application/octet-stream", "")
        url = str(media.get("url") or "").strip()
        if not url:
            return None
        # The key arrives URL-encoded in some payloads (%2F, %3D); base64-decode the real value.
        aes_key = unquote(str(media.get("aeskey") or "").strip())
        # fork: inbound video is capped at VIDEO_MAX_BYTES (10MB), same download/decrypt
        # pipeline as files.
        max_bytes = VIDEO_MAX_BYTES if kind == "video" else ABSOLUTE_MAX_BYTES
        try:
            step = "download"
            raw, headers = await self._download_remote_bytes(url, max_bytes=max_bytes)
            step = "decrypt"
            raw = self._decrypt_file_bytes(raw, aes_key) if aes_key else raw
        except Exception as exc:
            logger.debug("[%s] Failed to %s %s from %s: %s", self.name, step, kind, url, exc)
            return None
        content_type = str(headers.get("content-type") or "").split(";", 1)[0].strip() or "application/octet-stream"
        filename = self._bounded_filename(self._guess_filename(url, headers.get("content-disposition"), content_type))
        # fork: WeCom video URLs often carry no usable filename/extension — sniff the
        # container magic so the cached file gets a playable .mp4/.webm suffix.
        if kind == "video" and "." not in filename:
            filename += self._detect_video_ext(raw)
        ext = self._guess_extension(url, content_type, fallback=self._detect_image_ext(raw))
        # Images: never forward the CDN's generic octet-stream label — downstream classifiers
        # reject non-image MIMEs; derive it from the resolved extension instead.
        image_mime = content_type if content_type.startswith("image/") else ""
        return await self._store_media(kind, raw, ext, image_mime, filename, content_type, f" from {url}")

    async def _store_media(self, kind, raw, ext, image_mime, filename, doc_mime, origin) -> Optional[tuple[str, str]]:
        """Cache bytes as an image (``kind == "image"``) or a document; returns (path, mime)."""
        if kind != "image":
            return await cache_document_from_bytes_async(raw, filename), doc_mime
        try:
            return await cache_image_from_bytes_async(raw, ext), image_mime or self._mime_for_ext(ext, fallback="image/jpeg")
        except ValueError as exc:
            logger.warning("[%s] Rejected non-image bytes%s: %s", self.name, origin, exc)
            return None

    @staticmethod
    def _decode_base64(data: str) -> bytes:
        payload = data.split(",", 1)[-1].strip()
        # fork: WeCom strips trailing base64 padding in some callback fields
        # (e.g. image.base64 is often 43 chars). b64decode requires the
        # length to be a multiple of 4, so re-pad before decoding.
        payload = payload + "=" * ((4 - len(payload) % 4) % 4)
        return base64.b64decode(payload)

    @staticmethod
    def _detect_video_ext(data: bytes) -> str:
        """fork: sniff mp4 (ftyp box at offset 4) / webm (EBML magic); default mp4."""
        if data[:4] == b"\x1a\x45\xdf\xa3":
            return ".webm"
        if len(data) >= 8 and data[4:8] == b"ftyp":
            return ".mp4"
        return ".mp4"

    @staticmethod
    def _detect_image_ext(data: bytes) -> str:
        webp = ".webp" if data.startswith(b"RIFF") and data[8:12] == b"WEBP" else ".jpg"
        return next((ext for magic, ext in _IMAGE_MAGIC if data.startswith(magic)), webp)

    @staticmethod
    def _mime_for_ext(ext: str, fallback: str = "application/octet-stream") -> str:
        return mimetypes.types_map.get(ext.lower(), fallback)

    @staticmethod
    def _guess_extension(url: str, content_type: str, fallback: str) -> str:
        # WeCom's CDN labels images application/octet-stream; mimetypes maps that to ".bin",
        # which is truthy and used to win over the magic-byte fallback (#10085).
        ext = mimetypes.guess_extension(content_type) if content_type else None
        if ext == ".bin":
            ext = None
        return ext or Path(urlparse(url).path).suffix or fallback

    @staticmethod
    def _guess_filename(url: str, content_disposition: Optional[str], content_type: str) -> str:
        match = re.search(r'filename="?([^";]+)"?', content_disposition or "")
        if match:
            return match.group(1)
        name = Path(urlparse(url).path).name or "document"
        return name if "." in name else f"{name}{mimetypes.guess_extension(content_type) or '.bin'}"

    @staticmethod
    def _bounded_filename(filename: str) -> str:
        """fork: percent-decode and cap the cache name. WeCom hands non-ASCII names URL-encoded
        (``%E4%B8%80...``) — 9 bytes per char — so a long CJK name overflows the 255-byte
        filesystem limit, raises ENAMETOOLONG and (pre-fix) killed the receive loop. Codec errors
        are repaired because this also runs on outbound local paths, which may be already decoded."""
        decoded = unquote(str(filename or ""), errors="replace")
        suffix = Path(decoded).suffix
        suffix = suffix if len(suffix.encode("utf-8")) <= 20 else ""
        stem = decoded[:-len(suffix)] if suffix else decoded
        budget = _MAX_FILENAME_BYTES - len(suffix.encode("utf-8"))
        name = stem.encode("utf-8")[:budget].decode("utf-8", errors="ignore").rstrip(" .")
        return f"{name or 'document'}{suffix}"

    @staticmethod
    def _decrypt_file_bytes(encrypted_data: bytes, aes_key: str) -> bytes:
        if not encrypted_data:
            raise ValueError("encrypted_data is empty")
        if not aes_key:
            raise ValueError("aes_key is required")
        key = base64.b64decode(aes_key + '=' * ((4 - len(aes_key) % 4) % 4))  # WeCom doesn't pad base64 keys
        if len(key) != 32:
            raise ValueError(f"Invalid WeCom AES key length: expected 32 bytes, got {len(key)}")
        try:
            from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        except ImportError as exc:  # pragma: no cover - dependency is environment-specific
            raise RuntimeError("cryptography is required for WeCom media decryption") from exc
        decryptor = Cipher(algorithms.AES(key), modes.CBC(key[:16])).decryptor()
        decrypted = decryptor.update(encrypted_data) + decryptor.finalize()
        pad_len = decrypted[-1]
        if pad_len < 1 or pad_len > 32 or pad_len > len(decrypted):
            raise ValueError(f"Invalid PKCS#7 padding value: {pad_len}")
        if any(byte != pad_len for byte in decrypted[-pad_len:]):
            raise ValueError("Invalid PKCS#7 padding: padding bytes mismatch")
        return decrypted[:-pad_len]

    async def _download_remote_bytes(self, url: str, max_bytes: int) -> tuple[bytes, dict[str, str]]:
        from gateway.platforms.base import ssrf_redirect_guard
        from utils.url_safety import create_ssrf_safe_async_client, is_safe_url
        from plugins.platforms.wecom import adapter as _adapter_mod
        # fork: per-deployment SSRF opt-out — in Tencent Cloud VPCs the WeCom media hosts
        # (*.cos.<region>.myqcloud.com) resolve to the 169.254.0.0/16 link-local range for
        # in-VPC free egress, which url_safety blocks unconditionally. These URLs come from
        # the WeCom-signed webhook payload (not LLM-chosen), so operators may disable the
        # check via platforms.wecom.extra.disable_url_safety or WECOM_DISABLE_URL_SAFETY.
        _disable_url_safety = str(
            (self.config.extra or {}).get("disable_url_safety")
            or os.getenv("WECOM_DISABLE_URL_SAFETY", "")
        ).strip().lower() in {"true", "1", "yes", "on"}
        if not _disable_url_safety and not is_safe_url(url):
            raise ValueError(f"Blocked unsafe URL (SSRF protection): {url[:80]}")
        if not _adapter_mod.HTTPX_AVAILABLE:
            raise RuntimeError("httpx is required for WeCom media download")
        # fork: create_ssrf_safe_async_client installs a connect-time SSRF guard that the
        # opt-out above cannot turn off (it validates the resolved IP at TCP connect, before
        # any allow-list), so it blocks COS media hosts (169.254.x.x / 198.18.x.x in Tencent
        # VPCs) regardless of the opt-out. When URL safety is disabled, use a plain httpx
        # client while keeping the redirect-only guard as defense in depth — COS downloads
        # do not redirect, so it never fires for them.
        if _disable_url_safety:
            import httpx as _httpx
            client = _httpx.AsyncClient(timeout=30.0, follow_redirects=True, event_hooks={"response": [ssrf_redirect_guard]})
        else:
            client = self._http_client or create_ssrf_safe_async_client(timeout=30.0, follow_redirects=True, event_hooks={"response": [ssrf_redirect_guard]})
        try:
            async with client.stream("GET", url, headers={"User-Agent": "HermesAgent/1.0", "Accept": "*/*"}) as response:
                response.raise_for_status()
                headers = {key.lower(): value for key, value in response.headers.items()}
                content_length = headers.get("content-length")
                if content_length and content_length.isdigit() and int(content_length) > max_bytes:
                    raise ValueError(f"Remote media exceeds WeCom limit: {int(content_length)} bytes > {max_bytes} bytes")
                data = bytearray()
                async for chunk in response.aiter_bytes():
                    data.extend(chunk)
                    if len(data) > max_bytes:
                        raise ValueError(f"Remote media exceeds WeCom limit while downloading: {len(data)} bytes > {max_bytes} bytes")
                return bytes(data), headers
        finally:
            if client is not self._http_client:
                await client.aclose()

    @staticmethod
    def _guess_mime_type(filename: str) -> str:
        return mimetypes.guess_type(filename)[0] or ("audio/amr" if Path(filename).suffix.lower() == ".amr" else "application/octet-stream")

    @staticmethod
    def _normalize_content_type(content_type: str, filename: str) -> str:
        normalized = str(content_type or "").split(";", 1)[0].strip().lower()
        return normalized if normalized and normalized not in {"application/octet-stream", "text/plain"} else WeComMediaMixin._guess_mime_type(filename)

    @staticmethod
    def _detect_wecom_media_type(content_type: str) -> str:
        mime_type = str(content_type or "").strip().lower()
        return "voice" if mime_type == "application/ogg" else next((kind for prefix, kind in _MIME_PREFIX_KINDS if mime_type.startswith(prefix)), "file")

    @staticmethod
    def _apply_file_size_limits(file_size: int, detected_type: str, content_type: Optional[str] = None) -> dict[str, Any]:
        file_size_mb = file_size / (1024 * 1024)
        normalized_type = str(detected_type or "file").lower()
        normalized_content_type = str(content_type or "").strip().lower()
        if file_size > ABSOLUTE_MAX_BYTES:
            return _size_verdict(normalized_type, reject=_t("platform.wecom.media.file_too_large", size_mb=f"{file_size_mb:.2f}"))
        if normalized_type == "voice" and normalized_content_type and normalized_content_type not in VOICE_SUPPORTED_MIMES:
            return _size_verdict("file", downgrade=_t("platform.wecom.media.voice_format_downgraded", content_type=normalized_content_type))
        max_bytes, label_key, cap = _TYPE_LIMITS.get(normalized_type, (None, "", ""))
        if max_bytes is not None and file_size > max_bytes:
            return _size_verdict("file", downgrade=_t("platform.wecom.media.size_downgraded",
                                                      label=_t(label_key), size_mb=f"{file_size_mb:.2f}", cap=cap))
        return _size_verdict(normalized_type)

    @staticmethod
    def _looks_like_url(media_source: str) -> bool:
        return urlparse(str(media_source or "")).scheme in {"http", "https"}

    async def _load_outbound_media(self, media_source: str, file_name: Optional[str] = None) -> tuple[bytes, str, str]:
        source = str(media_source or "").strip()
        if not source:
            raise ValueError("media source is required")
        if re.fullmatch(r"<[^>\n]+>", source):
            raise ValueError(f"Media placeholder was not replaced with a real file path: {source}")
        parsed = urlparse(source)
        if parsed.scheme in {"http", "https"}:
            data, headers = await self._download_remote_bytes(source, max_bytes=ABSOLUTE_MAX_BYTES)
            resolved_name = file_name or self._guess_filename(source, headers.get("content-disposition"), headers.get("content-type", ""))
            return data, self._normalize_content_type(headers.get("content-type", ""), resolved_name), resolved_name
        local_path = Path(unquote(parsed.path) if parsed.scheme == "file" else source).expanduser()
        local_path = local_path if local_path.is_absolute() else (Path.cwd() / local_path).resolve()
        if not local_path.is_file():
            raise FileNotFoundError(f"Media file not found: {local_path}")
        resolved_name = self._bounded_filename(file_name or local_path.name)
        return local_path.read_bytes(), self._normalize_content_type("", resolved_name), resolved_name

    async def _prepare_outbound_media(self, media_source: str, file_name: Optional[str] = None) -> dict[str, Any]:
        data, content_type, resolved_name = await self._load_outbound_media(media_source, file_name=file_name)
        detected_type = self._detect_wecom_media_type(content_type)
        return {"data": data, "content_type": content_type, "file_name": resolved_name, "detected_type": detected_type, **self._apply_file_size_limits(len(data), detected_type, content_type)}

    async def _checked_request(self, cmd: str, body: dict[str, Any], operation: str) -> dict[str, Any]:
        self._raise_for_wecom_error(response := await self._send_request(cmd, body), operation)
        return response

    async def _upload_media_bytes(self, data: bytes, media_type: str, filename: str) -> dict[str, Any]:
        if not data:
            raise ValueError("Cannot upload empty media")
        total_size, total_chunks = len(data), (len(data) + UPLOAD_CHUNK_SIZE - 1) // UPLOAD_CHUNK_SIZE
        if total_chunks > MAX_UPLOAD_CHUNKS:
            raise ValueError(f"File too large: {total_chunks} chunks exceeds maximum of {MAX_UPLOAD_CHUNKS} chunks")
        init_payload = {"type": media_type, "filename": filename, "total_size": total_size, "total_chunks": total_chunks, "md5": hashlib.md5(data, usedforsecurity=False).hexdigest()}
        init_response = await self._checked_request(APP_CMD_UPLOAD_MEDIA_INIT, init_payload, "media upload init")
        upload_id = str(_dict_at(init_response, "body").get("upload_id") or "").strip()
        if not upload_id:
            raise RuntimeError(f"media upload init failed: missing upload_id in response {init_response}")
        for chunk_index, start in enumerate(range(0, total_size, UPLOAD_CHUNK_SIZE)):  # official SDK uses 0-based chunk indexes
            chunk_b64 = base64.b64encode(data[start : start + UPLOAD_CHUNK_SIZE]).decode("ascii")
            await self._checked_request(APP_CMD_UPLOAD_MEDIA_CHUNK, {"upload_id": upload_id, "chunk_index": chunk_index, "base64_data": chunk_b64}, f"media upload chunk {chunk_index}")
        finish_response = await self._checked_request(APP_CMD_UPLOAD_MEDIA_FINISH, {"upload_id": upload_id}, "media upload finish")
        finish_body = _dict_at(finish_response, "body")
        media_id = str(finish_body.get("media_id") or "").strip()
        if not media_id:
            raise RuntimeError(f"media upload finish failed: missing media_id in response {finish_response}")
        return {"type": str(finish_body.get("type") or media_type), "media_id": media_id, "created_at": finish_body.get("created_at")}

    async def _send_media_message(self, chat_id: str, media_type: str, media_id: str) -> dict[str, Any]:
        return await self._checked_request(APP_CMD_SEND, {"chatid": chat_id, **_media_body(media_type, media_id)}, "send media message")

    async def _send_followup_markdown(self, chat_id: str, content: str, reply_to: Optional[str] = None) -> Optional[SendResult]:
        if not content:
            return None
        result = await self.send(chat_id=chat_id, content=content, reply_to=reply_to)
        if not result.success:
            logger.warning("[%s] Follow-up markdown send failed: %s", self.name, result.error)
        return result

    async def _send_media_source(self, chat_id: str, media_source: str, caption: Optional[str] = None, file_name: Optional[str] = None, reply_to: Optional[str] = None) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        try:
            prepared = await self._prepare_outbound_media(media_source, file_name=file_name)
        except Exception as exc:
            if not isinstance(exc, FileNotFoundError):
                logger.error("[%s] Failed to prepare outbound media %s: %s", self.name, media_source, exc)
            return SendResult(success=False, error=str(exc))
        if prepared["rejected"]:
            text = self.warning_text(f"⚠️ {prepared['reject_reason']}", caption or "")
            if text:
                await self._send_followup_markdown(chat_id, text, reply_to=reply_to)
            return SendResult(success=False, error=prepared["reject_reason"])
        reply_req_id = self._cached_reply_req_id(chat_id, reply_to)
        # Active/expired stream owns the req_id (passive replyMedia is never acked): go proactive.
        if self._find_active_turn_for_chat(chat_id) or chat_id in self._stream_expired_chats:
            reply_req_id = None
        try:
            upload_result = await self._upload_media_bytes(prepared["data"], prepared["final_type"], prepared["file_name"])
            logger.info("[%s] upload_media_bytes OK: media_id=%s type=%s", self.name, upload_result.get("media_id"), prepared["final_type"])
            if reply_req_id:  # passive reply when a req_id is usable, else proactive APP_CMD_SEND
                media_response = await self._send_reply_request(reply_req_id, _media_body(prepared["final_type"], upload_result["media_id"]))
                self._raise_for_wecom_error(media_response, "send reply media message")
            else:
                media_response = await self._send_media_message(chat_id, prepared["final_type"], upload_result["media_id"])
            logger.info("[%s] %s OK: %s", self.name, "send_reply_media" if reply_req_id else "send_media_message", media_response)
        except TimeoutError:
            logger.error("[%s] TIMEOUT in _send_media_source for %s", self.name, media_source)
            return SendResult(success=False, error="Timeout sending media to WeCom")
        except Exception as exc:
            logger.error("[%s] Failed to send media %s: %s", self.name, media_source, exc)
            return SendResult(success=False, error=str(exc))
        raw: dict[str, Any] = {"upload": upload_result, "media": media_response}
        downgrade = self.warning_text(f"ℹ️ {prepared['downgrade_note']}") if prepared["downgraded"] and prepared["downgrade_note"] else None
        for key, text in (("caption", caption), ("downgrade", downgrade or None)):
            followup = await self._send_followup_markdown(chat_id, text, reply_to=reply_to) if text else None
            raw[key] = followup.raw_response if followup else None
            raw[f"{key}_error"] = followup.error if followup and not followup.success else None
        return SendResult(success=True, message_id=self._payload_req_id(media_response) or uuid.uuid4().hex[:12], raw_response=raw)

    async def send_image(self, chat_id: str, image_url: str, caption: Optional[str] = None, reply_to: Optional[str] = None, metadata: Optional[dict[str, Any]] = None) -> SendResult:
        result = await self._send_media_source(chat_id=chat_id, media_source=image_url, caption=caption, reply_to=reply_to)
        if result.success or not self._looks_like_url(image_url):
            return result
        logger.warning("[%s] Falling back to text send for image URL %s: %s", self.name, image_url, result.error)
        # absorbed from labs wecom (hermes-agent#160210): the URL as text is not the image —
        # turn-level delivered-media accounting must not count this as a delivered image.
        sent = await self.send(chat_id=chat_id, content=f"{caption}\n{image_url}" if caption else image_url, reply_to=reply_to)
        sent.link_fallback = True
        return sent

    async def send_image_file(self, chat_id: str, image_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, **kwargs) -> SendResult:
        return await self._send_media_source(chat_id=chat_id, media_source=image_path, caption=caption, reply_to=reply_to)

    async def send_document(self, chat_id: str, file_path: str, caption: Optional[str] = None, file_name: Optional[str] = None, reply_to: Optional[str] = None, **kwargs) -> SendResult:
        logger.info("[%s] send_document called: chat=%s file=%s", self.name, chat_id, file_path)
        return await self._send_media_source(chat_id=chat_id, media_source=file_path, caption=caption, file_name=file_name, reply_to=reply_to)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, **kwargs) -> SendResult:
        return await self._send_media_source(chat_id=chat_id, media_source=audio_path, caption=caption, reply_to=reply_to)

    async def send_video(self, chat_id: str, video_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, **kwargs) -> SendResult:
        return await self._send_media_source(chat_id=chat_id, media_source=video_path, caption=caption, reply_to=reply_to)
