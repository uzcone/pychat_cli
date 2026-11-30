import asyncio
from datetime import datetime

HOST = "0.0.0.0"
PORT = 9000

clients: dict[asyncio.StreamWriter, str] = {}
message_history: list[tuple[str, str, str]] = []


def now_time() -> str:
    return datetime.now().strftime("%H:%M")


def get_online_usernames() -> list[str]:
    names: list[str] = []
    for name in clients.values():
        if name not in names:
            names.append(name)
    return names


async def send_line(writer: asyncio.StreamWriter, line: str) -> None:
    try:
        writer.write((line + "\n").encode("utf-8"))
        await writer.drain()
    except Exception:
        pass


async def broadcast(line: str, exclude: asyncio.StreamWriter | None = None) -> None:
    dead: list[asyncio.StreamWriter] = []
    for writer in list(clients.keys()):
        if writer is exclude:
            continue
        try:
            writer.write((line + "\n").encode("utf-8"))
            await writer.drain()
        except Exception:
            dead.append(writer)

    for writer in dead:
        await remove_client(writer)


async def broadcast_users() -> None:
    names = get_online_usernames()
    payload = f"USERS|{len(names)}|{','.join(names)}"
    await broadcast(payload)


async def remove_client(writer: asyncio.StreamWriter) -> None:
    username = clients.pop(writer, None)
    try:
        writer.close()
        await writer.wait_closed()
    except Exception:
        pass

    if username:
        await broadcast(f"NOTICE|{now_time()}|{username} left the chat.")
        await broadcast_users()


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    addr = writer.get_extra_info("peername")
    print(f"[CONNECT] {addr}")
    username: str | None = None

    try:
        while True:
            raw = await reader.readline()
            if not raw:
                break

            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if not line:
                continue

            parts = line.split("|")
            cmd = parts[0].strip().upper()

            if cmd == "JOIN":
                candidate = parts[1].strip() if len(parts) > 1 else ""
                if not candidate:
                    await send_line(writer, "ERR|Username cannot be empty.")
                    continue

                if candidate in get_online_usernames():
                    await send_line(writer, "ERR|Username is already online.")
                    continue

                username = candidate
                clients[writer] = username
                await send_line(writer, f"OK|{username}")

                for sender, msg_time, text in message_history[-50:]:
                    safe_text = text.replace("\n", " ")
                    await send_line(writer, f"MSG|{sender}|{msg_time}|{safe_text}")

                names = get_online_usernames()
                await send_line(writer, f"USERS|{len(names)}|{','.join(names)}")

                await broadcast(f"NOTICE|{now_time()}|{username} joined the chat.", exclude=writer)
                await broadcast_users()
                print(f"[JOIN] {username} from {addr}")

            elif cmd == "MSG":
                if not username:
                    await send_line(writer, "ERR|Please JOIN first.")
                    continue

                text = "|".join(parts[1:]).strip()
                if not text:
                    continue

                msg_time = now_time()
                message_history.append((username, msg_time, text))
                await broadcast(f"MSG|{username}|{msg_time}|{text}")

            elif cmd == "USERS_REQ":
                names = get_online_usernames()
                await send_line(writer, f"USERS|{len(names)}|{','.join(names)}")

            elif cmd == "QUIT":
                break

            else:
                await send_line(writer, f"ERR|Unknown command: {cmd}")

    except asyncio.CancelledError:
        pass
    except Exception as exc:
        print(f"[ERROR] {addr}: {exc}")
    finally:
        await remove_client(writer)
        print(f"[DISCONNECT] {addr}")


async def main() -> None:
    server = await asyncio.start_server(handle_client, HOST, PORT)
    print(f"Async PyChat Server (NO JSON) running on {HOST}:{PORT}")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer stopped.")