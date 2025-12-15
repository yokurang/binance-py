import json

import websockets

from src.utils.core import setup_logger

logger = setup_logger("base-recorder")


async def connect_to_ws(ws_url: str, ws_message_parser):
    try:
        async with websockets.connect(
            ws_url,
            ping_interval=None,  # disable auto-ping (server handles it)
            ping_timeout=None,
            max_queue=None,
        ) as ws:
            logger.debug(f"Connected to {ws_url}")
            while True:
                try:
                    message = await ws.recv()
                    # TEXT
                    if isinstance(message, str):
                        try:
                            v = json.loads(message)
                            stream = v.get("stream", "")
                            data = v.get("data", v)

                            ws_message_parser(stream, data)

                        except json.JSONDecodeError:
                            logger.error(f"JSON parse error: {message}")

                except websockets.ConnectionClosedOK:
                    logger.info("Connection closed normally")
                    return

                except websockets.ConnectionClosedError as e:
                    logger.error(f"Connection closed with error: {e}")
                    return

    except Exception as e:
        logger.error(f"Exception connecting to WS: {e}")
