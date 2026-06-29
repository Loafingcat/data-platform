import logging
import os

from pymodbus.server import StartTcpServer

from simulator.modbus_server import RegisterUpdater, build_server_context

logger = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    host = os.environ.get("MODBUS_HOST", "0.0.0.0")
    port = int(os.environ.get("MODBUS_PORT", "502"))

    context, slaves = build_server_context()
    updater = RegisterUpdater(slaves)
    updater.start()

    logger.info("simulator: Modbus TCP server listening on %s:%s", host, port)
    try:
        StartTcpServer(context=context, address=(host, port))
    finally:
        updater.stop()


if __name__ == "__main__":
    main()
