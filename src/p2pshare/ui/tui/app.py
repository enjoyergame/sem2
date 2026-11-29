"""Терминальный интерфейс P2P Share."""

import asyncio
from argparse import ArgumentTypeError
from pathlib import Path

from rich.text import Text
from textual.app import App, ComposeResult
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.widgets import Button, DataTable, Footer, Header, Input, ProgressBar, Static

from p2pshare.core.app_core import AppCore
from p2pshare.core.control_protocol import parse_file_id
from p2pshare.discovery.peer_table import PeerTable
from p2pshare.discovery.udp import UdpDiscovery
from p2pshare.ui.cli import parse_address
from p2pshare.ui.formatting import ProgressTracker, format_size

# Цвет строки состояния в зависимости от типа сообщения
_STATUS_STYLES = {
    "info": "",
    "ok": "bold green",
    "error": "bold red",
    "busy": "bold cyan",
    "warn": "bold yellow",
}

_PANEL_TITLES = {
    "panel-peers": "1 · Пиры в сети",
    "panel-files": "2 · Файлы пира",
    "panel-download": "3 · Скачивание",
    "panel-share": "4 · Мои раздачи",
}


class P2PApp(App):
    TITLE = "P2P Share"
    BINDINGS = (("ctrl+q", "quit", "Выход"),)
    CSS = """
    VerticalScroll { padding: 0 1; }

    .panel {
        height: auto;
        margin-top: 1;
        padding: 0 1;
        border: round $primary;
        border-title-color: $accent;
        border-title-style: bold;
    }
    .hint { color: $text-muted; margin-bottom: 1; }

    DataTable { height: 7; margin-bottom: 1; }
    .row { height: auto; }
    .row Input { width: 1fr; }
    .row Button { margin-left: 1; }
    ProgressBar { margin: 1 0; }
    #shares { margin-bottom: 1; }

    #status {
        height: auto;
        min-height: 3;
        padding: 1 2;
        border-top: heavy $primary;
        background: $panel;
    }
    """

    def __init__(self, core: AppCore, peers: PeerTable, discovery: UdpDiscovery) -> None:
        super().__init__()
        self.core = core
        self.peers = peers
        self.discovery = discovery
        self._peer_rows = {}
        self._job: asyncio.Task | None = None

    def compose(self) -> ComposeResult:
        yield Header()
        with VerticalScroll():
            with Vertical(id="panel-peers", classes="panel"):
                yield Static(id="peers-hint", classes="hint")
                yield DataTable(id="peers", cursor_type="row", zebra_stripes=True)

            with Vertical(id="panel-files", classes="panel"):
                yield Static(
                    "Введи адрес пира (или выбери его выше) и нажми «Показать файлы».",
                    classes="hint",
                )
                with Horizontal(classes="row"):
                    yield Input(placeholder="IP:порт, например 192.168.0.5:47010", id="address")
                    yield Button("Показать файлы", id="files")
                yield DataTable(id="remote", cursor_type="row", zebra_stripes=True)

            with Vertical(id="panel-download", classes="panel"):
                yield Static(
                    "Выбери файл в таблице выше (↑↓ и Enter): ID подставится сам. "
                    "Той же кнопкой докачивается прерванная загрузка.",
                    classes="hint",
                )
                with Horizontal(classes="row"):
                    yield Input(placeholder="ID файла", id="file-id")
                    yield Button("Скачать / продолжить", id="download", variant="success")
                    yield Button("Пауза", id="pause", variant="warning", disabled=True)
                yield ProgressBar(total=100, show_eta=False)

            with Vertical(id="panel-share", classes="panel"):
                yield Static("Раздач пока нет.", id="shares")
                with Horizontal(classes="row"):
                    yield Input(placeholder="Полный путь к файлу, например C:\\tmp\\big.bin", id="path")
                    yield Button("Раздать", id="share", variant="primary")
        yield Static(id="status")
        yield Footer()

    def on_mount(self) -> None:
        for panel_id, title in _PANEL_TITLES.items():
            self.query_one(f"#{panel_id}").border_title = title
        self.sub_title = f"{self.core.config.name} · порт {self.core.port}"
        self.query_one("#peers", DataTable).add_columns("Имя", "Адрес", "Раздач")
        self.query_one("#remote", DataTable).add_columns("Файл", "Размер", "ID")
        self._say("info", "Tab — переход между полями, Enter — выбрать строку таблицы.")
        self.refresh_peers()
        self.set_interval(1, self.refresh_peers)

    def _say(self, kind: str, message: str) -> None:
        """Показать сообщение в строке состояния (цвет зависит от ``kind``)."""
        self.query_one("#status", Static).update(Text(message, style=_STATUS_STYLES[kind]))

    def refresh_peers(self) -> None:
        rows = {f"{p.host}:{p.port}": (p.name, p.shares) for p in self.peers.snapshot()}
        hint = self.query_one("#peers-hint", Static)
        if rows:
            hint.update("Выбери пира (↑↓ и Enter): его адрес подставится в поле ниже.")
        else:
            hint.update("Пиров пока не видно. Подожди несколько секунд или введи адрес вручную ниже.")
        if rows == self._peer_rows:
            return
        self._peer_rows = rows
        table = self.query_one("#peers", DataTable)
        table.clear()
        for address, (name, shares) in rows.items():
            table.add_row(Text(name), address, str(shares), key=address)

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        field = "#address" if event.data_table.id == "peers" else "#file-id"
        self.query_one(field, Input).value = event.row_key.value or ""

    def on_button_pressed(self, event: Button.Pressed) -> None:
        action = event.button.id
        if action == "pause":
            if self._job is not None:
                self._job.cancel()
        elif self._job is None or self._job.done():
            self._job = asyncio.create_task(self._run_action(action))

    async def stop_job(self) -> None:
        if self._job is not None and not self._job.done():
            self._job.cancel()
            await asyncio.gather(self._job, return_exceptions=True)

    async def _run_action(self, action: str) -> None:
        pause = self.query_one("#pause", Button)
        buttons = [self.query_one(f"#{name}", Button) for name in ("files", "share", "download")]
        for button in buttons:
            button.disabled = True
        pause.disabled = action != "download"
        self._say("busy", "Выполняется…")

        try:
            if action == "share":
                value = self.query_one("#path", Input).value.strip().strip('"')
                if not value:
                    raise ValueError("Укажи путь к файлу.")
                await self.core.catalog.share(Path(value).expanduser())
                items = self.core.catalog.items()
                self.query_one("#shares", Static).update(
                    Text(
                        "\n".join(
                            f"{item['name']} · {format_size(item['size'])} · ID: {item['file_id']}"
                            for item in items
                        )
                    )
                )
                self.discovery.announce()
                self._say("ok", "Раздача запущена. Другие пиры теперь видят этот файл.")
            else:
                host, port = parse_address(self.query_one("#address", Input).value.strip())
                if action == "files":
                    count = await self._list_files(host, port)
                    if count:
                        self._say("info", "Выбери файл в таблице (↑↓ и Enter) и нажми «Скачать».")
                    else:
                        self._say("warn", "У пира нет раздач.")
                else:
                    target = await self._download(host, port)
                    self._say("ok", f"Готово! Файл сохранён: {target}")
        except asyncio.CancelledError:
            self._say("warn", "Загрузка приостановлена. Нажми «Скачать / продолжить», чтобы продолжить.")
            raise
        except (ArgumentTypeError, OSError, RuntimeError, ValueError) as exc:
            self._say("error", f"Ошибка: {exc}")
        finally:
            pause.disabled = True
            for button in buttons:
                button.disabled = False

    async def _list_files(self, host: str, port: int) -> int:
        table = self.query_one("#remote", DataTable)
        table.clear()
        self.query_one("#file-id", Input).value = ""
        connection = await self.core.connections.connect(host, port)
        items = await self.core.control.list_files(connection.conn_id)
        for item in items:
            file_id = item["file_id"]
            if file_id not in table.rows:
                table.add_row(
                    Text(item["name"]),
                    format_size(item["size"]),
                    file_id[:12] + "…",
                    key=file_id,
                )
        return table.row_count

    async def _download(self, host: str, port: int) -> Path:
        file_id = parse_file_id(self.query_one("#file-id", Input).value.strip())
        bar = self.query_one(ProgressBar)
        tracker = ProgressTracker()
        bar.update(progress=0)

        def progress(done: int, total: int) -> None:
            bar.update(progress=100 * done / total if total else 100)
            self._say("busy", tracker.update(done, total))

        return await self.core.download(host, port, file_id, progress)