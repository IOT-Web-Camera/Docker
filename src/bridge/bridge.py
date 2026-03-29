import asyncio
import websockets
import json
import logging
from aiohttp import web

logging.getLogger('websockets').setLevel(logging.ERROR)

connected_devices = {}  # camera_name → websocket


async def handler(websocket):
    addr = websocket.remote_address
    print(f"🔌 Connexion depuis : {addr}")

    try:
        async for message in websocket:
            print(f"📥 Message brut reçu : {message}")
            try:
                data = json.loads(message)
            except json.JSONDecodeError:
                continue

            device_id = data.get("device_id")
            action    = data.get("action")

            # ── Enregistrement de la caméra ──
            if action == "REGISTER":
                connected_devices[device_id] = websocket
                print(f"✅ Caméra enregistrée : {device_id}")

                # Confirme l'enregistrement à la caméra
                await websocket.send(json.dumps({
                    "action": "REGISTER_OK",
                    "device_id": device_id
                }))

            # ── Commande vers une caméra ──
            elif action and action.startswith("CMD_"):
                target = data.get("target_cam")
                if target in connected_devices:
                    try:
                        await connected_devices[target].send(json.dumps({
                            "command": action,
                            "payload": data.get("payload", {})
                        }))
                        print(f"📡 {action} → {target}")
                    except Exception:
                        print(f"❌ Caméra déconnectée : {target}")
                        del connected_devices[target]
                else:
                    print(f"❓ Cible inconnue : {target}")

            # ── Infos remontées par la caméra vers Laravel ──
            elif action == "STATUS_REPORT":
                print(f"📊 Status de {device_id} : {data.get('payload')}")

                # Transmet à Laravel via HTTP
                try:
                    import aiohttp
                    async with aiohttp.ClientSession() as session:
                        await session.post(
                            "http://127.0.0.1/api/camera/status",
                            json={
                                "camera_name": device_id,
                                "payload": data.get("payload", {})
                            },
                            timeout=aiohttp.ClientTimeout(total=3)
                        )
                except Exception as e:
                    print(f"⚠️ Impossible de transmettre à Laravel : {e}")

            # ── Events envoyés par la caméra (telemetry, ACK, etc.) ──
            elif "type" in data:
                event_type = data["type"]
                payload    = data.get("payload", {})

                print(f"📡 Event reçu de {device_id} → {event_type} : {payload}")

                # Forward vers Laravel
                try:
                    import aiohttp
                    async with aiohttp.ClientSession() as session:
                        async with session.post(
                            "http://host.docker.internal/api/camera/event",
                            json={
                                "device": device_id,
                                "type": event_type,
                                "payload": payload
                            },
                            timeout=aiohttp.ClientTimeout(total=3)
                        ) as resp:
                            text = await resp.text()
                            print(f"➡️  Laravel réponse ({resp.status}) : {text}")
                except Exception as e:
                    print(f"❌ Impossible d'envoyer l'événement à Laravel : {e}")


    except websockets.exceptions.ConnectionClosed:
        print(f"ℹ️ Connexion fermée : {addr}")
    except Exception as e:
        print(f"⚠️ Erreur : {e}")
    finally:
        for cid, ws in list(connected_devices.items()):
            if ws == websocket:
                print(f"🗑️ Retrait : {cid}")
                del connected_devices[cid]


# ── Endpoint HTTP pour Laravel ──
async def http_cmd_handler(request):
    """Laravel POST ici pour envoyer une commande à une caméra"""
    try:
        data   = await request.json()
        target = data.get("target_cam")
        action = data.get("action")

        if target not in connected_devices:
            return web.json_response(
                {"error": f"Caméra '{target}' non connectée",
                 "connected": list(connected_devices.keys())},
                status=404
            )

        await connected_devices[target].send(json.dumps({
            "command": action,
            "payload": data.get("payload", {})
        }))

        print(f"📡 [HTTP→WS] {action} → {target}")
        return web.json_response({"ok": True})

    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)


async def http_status_handler(request):
    """Retourne les caméras connectées au bridge"""
    return web.json_response({
        "connected": list(connected_devices.keys()),
        "count": len(connected_devices)
    })

async def handle_message(device_id, msg):
    data = json.loads(msg)

    if data.get("type") == "event":
        # Forward to Laravel
        try:
            requests.post(
                "http://host.docker.internal/api/camera/event",
                json={
                    "device": device_id,
                    "event": data.get("event"),
                    "payload": data
                },
                timeout=2
            )
        except Exception as e:
            print("❌ Impossible d'envoyer l'événement à Laravel :", e)


async def main():
    # WebSocket pour les caméras
    ws_server = websockets.serve(handler, "0.0.0.0", 8765)

    # HTTP pour Laravel
    app = web.Application()
    app.router.add_post("/cmd",    http_cmd_handler)
    app.router.add_get("/status",  http_status_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", 8766)

    await asyncio.gather(
        ws_server,
        site.start()
    )

    print("🚀 Bridge démarré — WS:8765, HTTP:8766")
    print(f"   POST http://localhost:8766/cmd    ← Laravel envoie les ordres")
    print(f"   GET  http://localhost:8766/status ← état des connexions")
    await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())