import logging
from aiohttp import web

logger = logging.getLogger("multiforward.web")


class HealthWebServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 10000):
        self.host = host
        self.port = port
        self._app = web.Application()
        self._app.router.add_get("/", self._health_handler)
        self._app.router.add_head("/", self._health_handler)
        self._app.router.add_get("/health", self._health_handler)
        self._app.router.add_head("/health", self._health_handler)
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    async def _health_handler(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "service": "cinevault-multiforward"})

    async def start(self) -> None:
        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()
        logger.info(f"Health server listening on {self.host}:{self.port}")

    async def stop(self) -> None:
        if self._runner:
            await self._runner.cleanup()
          
