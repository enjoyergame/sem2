"""Интерфейс способа поиска пиров.

Сейчас реализован ``UdpDiscovery`` (свой протокол поверх UDP multicast и broadcast).
Другой способ (mDNS, DHT) достаточно реализовать с теми же методами и подставить
в ``AppCore`` / интерфейс, остальной код менять не нужно.
"""

from typing import Protocol


class DiscoveryBackend(Protocol):
    async def start(self) -> None:
        """Начать слушать сеть и объявлять себя."""

    async def stop(self) -> None:
        """Остановить поиск и освободить сокеты."""

    def announce(self) -> None:
        """Немедленно сообщить остальным о себе (например, после новой раздачи)."""