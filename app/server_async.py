import asyncio
import json
import struct

from . import storage
from .common import handle_request

HOST = "0.0.0.0"
PORT = 9001

MAX_CONNECTIONS = 2500
MAX_MESSAGE_SIZE = 1024 * 1024

connection_slots = asyncio.Semaphore(MAX_CONNECTIONS)


async def receive_message(reader):

    header = await reader.readexactly(4)

    length = struct.unpack("!I", header)[0]

    if length <= 0 or length > MAX_MESSAGE_SIZE:
        raise ValueError("Invalid message size")

    data = await reader.readexactly(length)

    return json.loads(data.decode("utf-8"))


async def send_message(writer, message):

    data = json.dumps(message).encode("utf-8")

    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError("Message too large")

    header = struct.pack("!I", len(data))

    writer.write(header + data)

    await writer.drain()


async def handle_client(reader, writer):

    async with connection_slots:

        try:

            while True:

                request = await asyncio.wait_for(
                    receive_message(reader),
                    timeout=45
                )

                response = await asyncio.to_thread(
                    handle_request,
                    request
                )

                await send_message(writer, response)

        except (
            asyncio.IncompleteReadError,
            asyncio.TimeoutError,
            ConnectionError
        ):
            pass

        except Exception as error:

            print("Error:", error)

        finally:

            writer.close()

            try:
                await writer.wait_closed()
            except Exception:
                pass


async def start_server():

    storage.initialize_database()

    server = await asyncio.start_server(
        handle_client,
        HOST,
        PORT,
        backlog=2048
    )

    print("Async server running on port", PORT)

    async with server:
        await server.serve_forever()


if __name__ == "__main__":

    asyncio.run(start_server())