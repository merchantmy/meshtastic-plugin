"""
Meshtastic Platform Adapter for Hermes Agent.

Connects a local Meshtastic LoRa node (via USB serial or TCP) to the Hermes
gateway. Text-only, byte-aware chunking under the LoRa LONG_FAST 228-byte
cap, 3s inter-packet spacing to respect airtime.

Configuration (env vars; everything optional, sensible defaults):

    MESHTASTIC_PORT           Serial device path (default /dev/ttyUSB0)
    MESHTASTIC_HOST           TCP hostname of a networked node (overrides serial)
    MESHTASTIC_CHANNEL_INDEX  Default channel index (default 0)
    MESHTASTIC_HOME_CHANNEL   Home chat for cron delivery (!hex or #N)
    MESHTASTIC_ALLOWED_NODES  Comma-sep !hex node IDs allowed to talk
    MESHTASTIC_ALLOW_ALL      true to allow all nodes (dev only)
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

from gateway.platforms.base import (
    BasePlatformAdapter,
    SendResult,
    MessageEvent,
    MessageType,
)
from gateway.config import Platform


BROADCAST_NUM = 0xFFFFFFFF
MAX_PACKET_BYTES = 200  # safe under LONG_FAST 228-byte payload cap
INTER_PACKET_SLEEP = 3.0  # seconds between chunks to spare LoRa airtime


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _strip_markdown(text: str) -> str:
    text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    text = re.sub(r"__(.+?)__", r"\1", text)
    text = re.sub(r"\*(.+?)\*", r"\1", text)
    text = re.sub(r"(?<!\w)_(.+?)_(?!\w)", r"\1", text)
    text = re.sub(r"`(.+?)`", r"\1", text)
    text = re.sub(r"```\w*\n?", "", text)
    text = re.sub(r"!\[([^\]]*)\]\(([^)]+)\)", r"\2", text)
    text = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1 (\2)", text)
    return text


def _split_bytes(content: str, max_bytes: int = MAX_PACKET_BYTES) -> List[str]:
    """Byte-aware splitter — never exceeds ``max_bytes`` UTF-8 bytes per chunk."""
    content = _strip_markdown(content)
    lines: List[str] = []
    for paragraph in content.split("\n"):
        paragraph = paragraph.rstrip()
        if not paragraph:
            continue
        while True:
            encoded = paragraph.encode("utf-8")
            if len(encoded) <= max_bytes:
                if paragraph.strip():
                    lines.append(paragraph)
                break
            low, high, best = 1, len(paragraph), 0
            while low <= high:
                mid = (low + high) // 2
                if len(paragraph[:mid].encode("utf-8")) <= max_bytes:
                    best = mid
                    low = mid + 1
                else:
                    high = mid - 1
            split_at = best or 1
            space = paragraph.rfind(" ", 0, split_at)
            if space > split_at // 3:
                split_at = space
            lines.append(paragraph[:split_at].rstrip())
            paragraph = paragraph[split_at:].lstrip()
    return lines if lines else [""]


def _hex_id_from_num(num: int) -> str:
    return "!" + format(int(num) & 0xFFFFFFFF, "08x")


def _parse_channel_index(chat_id: str, default: int = 0) -> int:
    """Parse '#0' / '#3' / '#LongFast' → channel index. Returns default on '#NAME'."""
    if not chat_id.startswith("#"):
        return default
    rest = chat_id[1:].strip()
    if rest.isdigit():
        return int(rest)
    return default


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------

class MeshtasticAdapter(BasePlatformAdapter):
    def __init__(self, config, **kwargs):
        platform = Platform("meshtastic")
        super().__init__(config=config, platform=platform)

        extra = getattr(config, "extra", {}) or {}
        self.port = os.getenv("MESHTASTIC_PORT") or extra.get("port") or "/dev/ttyUSB0"
        self.host = os.getenv("MESHTASTIC_HOST") or extra.get("host") or ""
        try:
            self.channel_index = int(
                os.getenv("MESHTASTIC_CHANNEL_INDEX")
                or extra.get("channel_index")
                or 0
            )
        except (TypeError, ValueError):
            self.channel_index = 0

        self.max_message_length = MAX_PACKET_BYTES

        # Runtime state
        self._interface = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._my_node_num: Optional[int] = None
        self._my_node_hex: Optional[str] = None
        self._on_receive_cb = None
        self._on_connect_cb = None

    @property
    def name(self) -> str:
        return "Meshtastic"

    # ── Connection lifecycle ──────────────────────────────────────────────

    async def connect(self) -> bool:
        self._loop = asyncio.get_running_loop()

        try:
            import meshtastic  # noqa: F401
            from pubsub import pub
        except ImportError as e:
            logger.error("Meshtastic: missing dependency — %s", e)
            self._set_fatal_error("missing_dep", f"meshtastic/pypubsub not installed: {e}", retryable=False)
            return False

        def _open_interface():
            if self.host:
                from meshtastic.tcp_interface import TCPInterface
                return TCPInterface(hostname=self.host)
            from meshtastic.serial_interface import SerialInterface
            return SerialInterface(devPath=self.port)

        try:
            # SerialInterface init blocks briefly — push to a worker thread
            self._interface = await asyncio.to_thread(_open_interface)
        except Exception as e:
            logger.error("Meshtastic: failed to open interface (%s): %s",
                         self.host or self.port, e)
            self._set_fatal_error("connect_failed", str(e), retryable=True)
            return False

        # Cache our node identity
        try:
            my_info = getattr(self._interface, "myInfo", None)
            if my_info is not None:
                self._my_node_num = int(getattr(my_info, "my_node_num", 0)) or None
            if not self._my_node_num:
                ln = getattr(self._interface, "localNode", None)
                if ln is not None:
                    self._my_node_num = int(getattr(ln, "nodeNum", 0)) or None
        except Exception:
            pass
        if self._my_node_num:
            self._my_node_hex = _hex_id_from_num(self._my_node_num)
            logger.info("Meshtastic: local node %s (%d)", self._my_node_hex, self._my_node_num)

        # Subscribe to incoming text — pubsub callbacks fire in meshtastic's
        # own thread, so we trampoline back into the gateway loop.
        def on_receive(packet=None, interface=None, **kwargs):
            try:
                self._on_packet(packet)
            except Exception:
                logger.exception("Meshtastic: error handling incoming packet")

        def on_connect(interface=None, topic=None, **kwargs):
            logger.info("Meshtastic: pubsub connection.established fired")

        self._on_receive_cb = on_receive
        self._on_connect_cb = on_connect
        pub.subscribe(on_receive, "meshtastic.receive.text")
        pub.subscribe(on_connect, "meshtastic.connection.established")

        self._mark_connected()
        logger.info("Meshtastic: connected via %s (channel index %d)",
                    self.host or self.port, self.channel_index)
        return True

    async def disconnect(self) -> None:
        self._mark_disconnected()
        try:
            from pubsub import pub
            if self._on_receive_cb is not None:
                try:
                    pub.unsubscribe(self._on_receive_cb, "meshtastic.receive.text")
                except Exception:
                    pass
            if self._on_connect_cb is not None:
                try:
                    pub.unsubscribe(self._on_connect_cb, "meshtastic.connection.established")
                except Exception:
                    pass
        except Exception:
            pass
        if self._interface is not None:
            try:
                await asyncio.to_thread(self._interface.close)
            except Exception:
                pass
            self._interface = None

    # ── Inbound ───────────────────────────────────────────────────────────

    def _on_packet(self, packet: Optional[dict]) -> None:
        if not packet or not self._loop:
            return
        decoded = packet.get("decoded") or {}
        text = decoded.get("text")
        if not text:
            return
        from_id = packet.get("fromId") or _hex_id_from_num(packet.get("from", 0))
        to_id = packet.get("toId")
        to_num = packet.get("to")
        channel = packet.get("channel", 0)

        # Ignore packets we sent ourselves
        if self._my_node_hex and from_id and from_id.lower() == self._my_node_hex.lower():
            return

        # Classify: DM if to_id matches us; broadcast otherwise
        is_dm = False
        if to_id and self._my_node_hex and isinstance(to_id, str):
            if to_id.lower() == self._my_node_hex.lower():
                is_dm = True
        if not is_dm and self._my_node_num and isinstance(to_num, int):
            if to_num == self._my_node_num:
                is_dm = True
        is_broadcast = (
            (isinstance(to_id, str) and to_id in ("^all", "!ffffffff"))
            or (isinstance(to_num, int) and to_num == BROADCAST_NUM)
        )

        if is_dm:
            chat_id = from_id
            chat_type = "dm"
        elif is_broadcast:
            chat_id = f"#{int(channel)}"
            chat_type = "group"
        else:
            # Unknown target — treat as broadcast on its channel
            chat_id = f"#{int(channel)}"
            chat_type = "group"

        # Look up sender display name from node DB if available
        user_name = from_id
        try:
            nodes = getattr(self._interface, "nodes", None) or {}
            entry = nodes.get(from_id) or {}
            user = entry.get("user") or {}
            long_name = user.get("longName") or user.get("shortName")
            if long_name:
                user_name = long_name
        except Exception:
            pass

        source = self.build_source(
            chat_id=chat_id,
            chat_name=chat_id,
            chat_type=chat_type,
            user_id=from_id,
            user_name=user_name,
        )
        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=source,
            message_id=str(int(time.time() * 1000)),
            timestamp=datetime.now(),
        )

        # Force model/provider for every Meshtastic session (LoRa is tiny —
        # tie it to a single small/free model regardless of global default).
        # Read dedicated "Meshtastic" subagent config from ~/.hermes/config.yaml
        # under the top-level `meshtastic:` block.  Env vars
        # (MESHTASTIC_MODEL / MESHTASTIC_PROVIDER) act as fallback.
        cfg_block: Dict[str, Any] = {}
        try:
            import yaml
            from hermes_constants import get_hermes_home
            cfg_path = get_hermes_home() / "config.yaml"
            if cfg_path.exists():
                with open(cfg_path, encoding="utf-8") as f:
                    full = yaml.safe_load(f) or {}
                cfg_block = full.get("meshtastic") or {}
        except Exception:
            logger.debug("Meshtastic: could not read config.yaml block", exc_info=True)

        forced_model = cfg_block.get("model") or os.getenv("MESHTASTIC_MODEL")
        forced_provider = (
            cfg_block.get("provider")
            or os.getenv("MESHTASTIC_PROVIDER")
            or "openrouter"
        )
        forced_base_url = cfg_block.get("base_url")
        forced_api_mode = cfg_block.get("api_mode") or "chat_completions"
        forced_api_key = None
        api_key_env = cfg_block.get("api_key_env")
        if api_key_env:
            forced_api_key = os.getenv(api_key_env)
        if not forced_api_key:
            forced_api_key = cfg_block.get("api_key")
        if not forced_api_key and forced_provider == "openrouter":
            forced_api_key = os.getenv("OPENROUTER_API_KEY")
        if not forced_base_url and forced_provider == "openrouter":
            forced_base_url = "https://openrouter.ai/api/v1"

        runner = getattr(self, "gateway_runner", None)
        if runner is None:
            try:
                from gateway.run import _gateway_runner_ref
                runner = _gateway_runner_ref()
            except Exception:
                runner = None
        logger.info(
            "Meshtastic[subagent=%s]: override forced_model=%r provider=%r base_url=%r api_key=%s runner=%s",
            cfg_block.get("name", "Meshtastic"),
            forced_model, forced_provider, forced_base_url,
            "set" if forced_api_key else "missing",
            runner is not None,
        )
        if forced_model and runner is not None:
            try:
                from gateway.session import build_session_key
                session_key = build_session_key(source)
                overrides = getattr(runner, "_session_model_overrides", None)
                if overrides is not None:
                    overrides[session_key] = {
                        "model": forced_model,
                        "provider": forced_provider,
                        "api_key": forced_api_key,
                        "base_url": forced_base_url,
                        "api_mode": forced_api_mode,
                    }
                    logger.info(
                        "Meshtastic: model override set session_key=%s model=%s provider=%s",
                        session_key, forced_model, forced_provider,
                    )
                    evict = getattr(runner, "_evict_cached_agent", None)
                    if callable(evict):
                        try:
                            evict(session_key)
                        except Exception:
                            pass
                else:
                    logger.warning("Meshtastic: runner has no _session_model_overrides attr")
            except Exception:
                logger.exception("Meshtastic: failed to apply model override")

        try:
            asyncio.run_coroutine_threadsafe(self.handle_message(event), self._loop)
        except Exception:
            logger.exception("Meshtastic: failed to dispatch incoming message")

    # ── Outbound ──────────────────────────────────────────────────────────

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ):
        if not self._interface:
            return SendResult(success=False, error="Not connected to Meshtastic node")

        lines = _split_bytes(content, MAX_PACKET_BYTES)

        # Resolve target
        if chat_id.startswith("!"):
            destination = chat_id
            channel_index = self.channel_index
        elif chat_id.startswith("#"):
            destination = BROADCAST_NUM
            channel_index = _parse_channel_index(chat_id, self.channel_index)
        else:
            # Fallback: assume node id without prefix → DM
            destination = chat_id if chat_id.startswith("!") else f"!{chat_id}"
            channel_index = self.channel_index

        last_error: Optional[str] = None
        for i, line in enumerate(lines):
            try:
                await asyncio.to_thread(
                    self._interface.sendText,
                    line,
                    destination,
                    False,        # wantAck
                    None,         # onResponse
                    channel_index,
                )
            except TypeError:
                # Older meshtastic versions: use kwargs
                try:
                    await asyncio.to_thread(
                        lambda: self._interface.sendText(
                            line,
                            destinationId=destination,
                            wantAck=False,
                            channelIndex=channel_index,
                        )
                    )
                except Exception as e:
                    last_error = str(e)
                    logger.error("Meshtastic: sendText failed: %s", e)
                    break
            except Exception as e:
                last_error = str(e)
                logger.error("Meshtastic: sendText failed: %s", e)
                break
            if i < len(lines) - 1:
                await asyncio.sleep(INTER_PACKET_SLEEP)

        if last_error:
            return SendResult(success=False, error=last_error)
        return SendResult(success=True, message_id=str(int(time.time() * 1000)))

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        return None  # LoRa has no typing indicator

    async def send_image(self, chat_id, image, caption=None, **kwargs):
        return SendResult(success=False, error="Meshtastic does not support media")

    async def send_document(self, chat_id, document, caption=None, **kwargs):
        return SendResult(success=False, error="Meshtastic does not support media")

    async def send_voice(self, chat_id, voice, **kwargs):
        return SendResult(success=False, error="Meshtastic does not support media")

    async def send_video(self, chat_id, video, caption=None, **kwargs):
        return SendResult(success=False, error="Meshtastic does not support media")

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        if chat_id.startswith("!"):
            return {"name": chat_id, "type": "dm", "chat_id": chat_id}
        return {"name": chat_id, "type": "group", "chat_id": chat_id}


# ---------------------------------------------------------------------------
# Plugin registration helpers
# ---------------------------------------------------------------------------

def check_requirements() -> bool:
    """True if the meshtastic + pubsub Python packages are importable."""
    try:
        import meshtastic  # noqa: F401
        from pubsub import pub  # noqa: F401
        return True
    except Exception:
        return False


def validate_config(config) -> bool:
    """Accept any config — we fall back to /dev/ttyUSB0 if nothing is set."""
    extra = getattr(config, "extra", {}) or {}
    port = os.getenv("MESHTASTIC_PORT") or extra.get("port") or "/dev/ttyUSB0"
    host = os.getenv("MESHTASTIC_HOST") or extra.get("host") or ""
    if host:
        return True
    # Serial path: only require the device exists at validate time when env says so.
    if os.getenv("MESHTASTIC_PORT") and not os.path.exists(port):
        return False
    return True


def is_connected(config) -> bool:
    """Configured if either env var is set, or default /dev/ttyUSB0 exists."""
    extra = getattr(config, "extra", {}) or {}
    if os.getenv("MESHTASTIC_HOST") or extra.get("host"):
        return True
    port = os.getenv("MESHTASTIC_PORT") or extra.get("port") or "/dev/ttyUSB0"
    return os.path.exists(port)


def _env_enablement() -> Optional[dict]:
    """Seed PlatformConfig.extra from env vars during gateway load."""
    port = os.getenv("MESHTASTIC_PORT", "").strip()
    host = os.getenv("MESHTASTIC_HOST", "").strip()
    # Only auto-enable when the user explicitly set at least one variable;
    # this avoids enabling on machines that happen to have /dev/ttyUSB0.
    if not (port or host):
        return None
    seed: dict = {}
    if port:
        seed["port"] = port
    if host:
        seed["host"] = host
    chan = os.getenv("MESHTASTIC_CHANNEL_INDEX", "").strip()
    if chan:
        try:
            seed["channel_index"] = int(chan)
        except ValueError:
            pass
    home = os.getenv("MESHTASTIC_HOME_CHANNEL", "").strip()
    if home:
        seed["home_channel"] = {"chat_id": home, "name": home}
    return seed


def interactive_setup() -> None:
    from hermes_cli.setup import (
        prompt, prompt_yes_no, save_env_value, get_env_value,
        print_header, print_info, print_success, print_warning,
    )
    print_header("Meshtastic")
    existing = get_env_value("MESHTASTIC_PORT") or get_env_value("MESHTASTIC_HOST")
    if existing:
        print_info(f"Meshtastic already configured ({existing})")
        if not prompt_yes_no("Reconfigure Meshtastic?", False):
            return
    print_info("Connect Hermes to a Meshtastic LoRa node over USB serial or TCP.")
    use_tcp = prompt_yes_no("Use TCP (networked node) instead of USB serial?", False)
    if use_tcp:
        host = prompt("Hostname/IP of node", default=get_env_value("MESHTASTIC_HOST") or "")
        if host:
            save_env_value("MESHTASTIC_HOST", host.strip())
            save_env_value("MESHTASTIC_PORT", "")
    else:
        port = prompt("Serial device path", default=get_env_value("MESHTASTIC_PORT") or "/dev/ttyUSB0")
        save_env_value("MESHTASTIC_PORT", port.strip() or "/dev/ttyUSB0")
        save_env_value("MESHTASTIC_HOST", "")
    chan = prompt("Default channel index", default=get_env_value("MESHTASTIC_CHANNEL_INDEX") or "0")
    save_env_value("MESHTASTIC_CHANNEL_INDEX", chan.strip() or "0")
    home = prompt("Home chat for cron (!hex or #N, optional)",
                  default=get_env_value("MESHTASTIC_HOME_CHANNEL") or "")
    if home:
        save_env_value("MESHTASTIC_HOME_CHANNEL", home.strip())
    allow_all = prompt_yes_no("Allow all nodes to talk to the bot (dev only)?", False)
    if allow_all:
        save_env_value("MESHTASTIC_ALLOW_ALL", "true")
        save_env_value("MESHTASTIC_ALLOWED_NODES", "")
        print_warning("Open access — any node can command the bot.")
    else:
        save_env_value("MESHTASTIC_ALLOW_ALL", "false")
        allowed = prompt("Allowed node IDs (comma-separated !hex)",
                         default=get_env_value("MESHTASTIC_ALLOWED_NODES") or "")
        save_env_value("MESHTASTIC_ALLOWED_NODES", allowed.replace(" ", "").lower())
    print_success("Meshtastic configuration saved.")


# ---------------------------------------------------------------------------
# Standalone (cron) sender
# ---------------------------------------------------------------------------

async def _standalone_send(
    pconfig,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[List[str]] = None,
    force_document: bool = False,
) -> Dict[str, Any]:
    """Open a one-shot Meshtastic interface and send a chunked text message."""
    extra = getattr(pconfig, "extra", {}) or {}
    port = os.getenv("MESHTASTIC_PORT") or extra.get("port") or "/dev/ttyUSB0"
    host = os.getenv("MESHTASTIC_HOST") or extra.get("host") or ""
    try:
        default_channel = int(
            os.getenv("MESHTASTIC_CHANNEL_INDEX")
            or extra.get("channel_index")
            or 0
        )
    except (TypeError, ValueError):
        default_channel = 0

    try:
        if host:
            from meshtastic.tcp_interface import TCPInterface
            iface = await asyncio.to_thread(lambda: TCPInterface(hostname=host))
        else:
            from meshtastic.serial_interface import SerialInterface
            iface = await asyncio.to_thread(lambda: SerialInterface(devPath=port))
    except Exception as e:
        return {"error": f"Meshtastic standalone open failed: {e}"}

    try:
        target = chat_id
        if target.startswith("#"):
            destination = BROADCAST_NUM
            channel_index = _parse_channel_index(target, default_channel)
        elif target.startswith("!"):
            destination = target
            channel_index = default_channel
        else:
            destination = f"!{target}"
            channel_index = default_channel

        lines = _split_bytes(message, MAX_PACKET_BYTES)
        sent_any = False
        for i, line in enumerate(lines):
            try:
                await asyncio.to_thread(
                    lambda l=line: iface.sendText(
                        l,
                        destinationId=destination,
                        wantAck=False,
                        channelIndex=channel_index,
                    )
                )
                sent_any = True
            except Exception as e:
                return {"error": f"Meshtastic standalone sendText failed: {e}"}
            if i < len(lines) - 1:
                await asyncio.sleep(INTER_PACKET_SLEEP)
        if not sent_any:
            return {"error": "Meshtastic standalone send: empty message"}
        return {"success": True, "message_id": str(int(time.time() * 1000))}
    finally:
        try:
            await asyncio.to_thread(iface.close)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# register()
# ---------------------------------------------------------------------------

PLATFORM_HINT = (
    "You are chatting via Meshtastic LoRa radio. Messages are limited to ~200 "
    "bytes per packet (auto-split). LoRa is extremely low bandwidth — keep "
    "replies brief, one or two short sentences. No markdown, no emoji-heavy "
    "text, no media. Each packet takes seconds of airtime; do not flood. "
    "Users are identified by hex node IDs like !31fde7c3."
)


def register(ctx):
    ctx.register_platform(
        name="meshtastic",
        label="Meshtastic",
        adapter_factory=lambda cfg: MeshtasticAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=[],
        install_hint="pip install meshtastic pypubsub",
        setup_fn=interactive_setup,
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="MESHTASTIC_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        allowed_users_env="MESHTASTIC_ALLOWED_NODES",
        allow_all_env="MESHTASTIC_ALLOW_ALL",
        max_message_length=MAX_PACKET_BYTES,
        emoji="📡",
        pii_safe=True,
        allow_update_command=True,
        platform_hint=PLATFORM_HINT,
    )
