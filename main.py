import asyncio
import aiohttp
import operator
import re
from typing import List, Dict
import apprise


class PrometheusAppriseAlerts:
    OPERATORS = {
        ">": operator.gt,
        "<": operator.lt,
        "=": operator.eq,
        "!=": operator.ne,
    }

    CONDITION_REGEX = re.compile(
        r"^\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(>|<|=|!=)\s*([0-9.]+)\s*$"
    )

    def __init__(self, config: List[Dict], telegram_bot_token: str):
        self.config = config
        self.token = telegram_bot_token
        self.tasks = []
        self._stop = False

    async def start(self):
        async with aiohttp.ClientSession() as session:
            self.tasks = [
                asyncio.create_task(self._worker(cfg, session))
                for cfg in self.config
            ]
            await asyncio.gather(*self.tasks)

    def stop(self):
        self._stop = True
        for task in self.tasks:
            task.cancel()

    async def _worker(self, cfg: Dict, session: aiohttp.ClientSession):
        interval = self._parse_interval(cfg["every"])

        while not self._stop:
            try:
                metrics = await self._fetch_metrics(session, cfg["metrics_url"])

                if self._check_condition(metrics, cfg["condition"]):
                    await self._send_alert(cfg)

            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Error processing {cfg['metrics_url']}: {e}")

            await asyncio.sleep(interval)

    def _parse_interval(self, interval_str: str) -> int:
        unit = interval_str[-1]
        value = int(interval_str[:-1])

        if unit == "s":
            return value
        elif unit == "m":
            return value * 60
        elif unit == "h":
            return value * 3600
        else:
            raise ValueError(f"Unknown interval format: {interval_str}")

    async def _fetch_metrics(self, session: aiohttp.ClientSession, url: str) -> Dict[str, float]:
        async with session.get(url, timeout=10) as response:
            response.raise_for_status()
            text = await response.text()

        metrics = {}
        for line in text.splitlines():
            if line.startswith("#") or not line.strip():
                continue

            parts = line.split()
            if len(parts) != 2:
                continue

            name, value = parts
            try:
                metrics[name] = float(value)
            except ValueError:
                continue

        return metrics

    def _check_condition(self, metrics: Dict[str, float], condition: str) -> bool:
        match = self.CONDITION_REGEX.match(condition)
        if not match:
            raise ValueError(f"Invalid condition format: {condition}")

        metric_name, op_symbol, threshold = match.groups()
        threshold = float(threshold)

        if metric_name not in metrics:
            return False

        op_func = self.OPERATORS[op_symbol]
        return op_func(metrics[metric_name], threshold)

    async def _send_alert(self, cfg: Dict):
        chat_id = cfg["telegram_chat_id"]

        apobj = apprise.Apprise()
        url = f"tgram://{self.token}/{chat_id}"
        apobj.add(url)

        message = (
            f"🚨 Alert!\n"
            f"URL: {cfg['metrics_url']}\n"
            f"Condition: {cfg['condition']} triggered"
        )

        # apprise синхронный → выносим в thread pool
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(
            None,
            lambda: apobj.notify(
                body=message,
                title="Prometheus Alert"
            )
        )

config = [
    {
        "metrics_url": "http://localhost:9090/metrics",
        "condition": "http_requests_total > 1000",
        "telegram_chat_id": "123456789",
        "every": "10s",
    },
    {
        "metrics_url": "http://localhost:9100/metrics",
        "condition": "cpu_usage < 0.5",
        "telegram_chat_id": "123456789",
        "every": "30s",
    },
]


async def main():
    alerts = PrometheusAppriseAlerts(config, "YOUR_BOT_TOKEN")
    try:
        await alerts.start()
    except KeyboardInterrupt:
        alerts.stop()


asyncio.run(main())
