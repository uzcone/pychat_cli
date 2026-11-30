import asyncio
import sys

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 9000

online_users: list[str] = []
online_count: int = 0
joined_ok: bool = False


def render_online_status() -> None:
    if online_users:
        users_str = ", ".join(online_users)
    else:
        users_str = "none"
    print(f"\n[Online now: {online_count} online] -> {users_str}")


async def send_line(writer: asyncio.StreamWriter, line: str) -> None:
    writer.write((line + "\n").encode("utf-8"))
    await writer.drain()


async def receive_loop(reader: asyncio.StreamReader) -> None:
    global online_users, online_count, joined_ok

    while True:
        raw = await reader.readline()
        if not raw:
            print("\n[Disconnected from server]")
            break

        line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
        if not line:
            continue

        parts = line.split("|")
        msg_type = parts[0]

        if msg_type == "OK":
            joined_ok = True
            user = parts[1] if len(parts) > 1 else ""
            print(f"\nConnected as '{user}'. Type messages and press Enter.")
            print("Commands: /users (online list), /quit (exit)\n")

        elif msg_type == "ERR":
            reason = "|".join(parts[1:]) if len(parts) > 1 else "Error"
            print(f"\n[Error] {reason}")

        elif msg_type == "MSG":
            sender = parts[1] if len(parts) > 1 else "User"
            msg_time = parts[2] if len(parts) > 2 else "--:--"
            text = "|".join(parts[3:]) if len(parts) > 3 else ""
            print(f"[{msg_time}] {sender}: {text}")

        elif msg_type == "NOTICE":
            msg_time = parts[1] if len(parts) > 1 else "--:--"
            text = "|".join(parts[2:]) if len(parts) > 2 else ""
            print(f"--- [{msg_time}] {text} ---")

        elif msg_type == "USERS":
            count_str = parts[1] if len(parts) > 1 else "0"
            names_str = parts[2] if len(parts) > 2 else ""
            try:
                online_count = int(count_str)
            except ValueError:
                online_count = 0

            online_users = [n.strip() for n in names_str.split(",") if n.strip()]
            if online_count == 0 and online_users:
                online_count = len(online_users)
            render_online_status()


async def read_input_line(prompt: str = "") -> str:
    if prompt:
        sys.stdout.write(prompt)
        sys.stdout.flush()
    loop = asyncio.get_running_loop()
    line = await loop.run_in_executor(None, sys.stdin.readline)
    return line


async def main() -> None:
    host = sys.argv[1] if len(sys.argv) > 1 else SERVER_HOST
    port = int(sys.argv[2]) if len(sys.argv) > 2 else SERVER_PORT

    reader, writer = await asyncio.open_connection(host, port)
    recv_task = asyncio.create_task(receive_loop(reader))

    try:
        while True:
            name_raw = await read_input_line("Enter username: ")
            if not name_raw:
                return
            username = name_raw.strip()
            if not username:
                print("Username cannot be empty.")
                continue

            await send_line(writer, f"JOIN|{username}")
            await asyncio.sleep(0.25)
            if joined_ok:
                break

        while not recv_task.done():
            line_raw = await read_input_line()
            if not line_raw:
                break
            text = line_raw.rstrip("\r\n")
            if not text.strip():
                continue

            cmd = text.strip()
            if cmd == "/quit":
                await send_line(writer, "QUIT")
                break
            elif cmd == "/users":
                await send_line(writer, "USERS_REQ")
            else:
                await send_line(writer, f"MSG|{text}")

    finally:
        recv_task.cancel()
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nExited.")