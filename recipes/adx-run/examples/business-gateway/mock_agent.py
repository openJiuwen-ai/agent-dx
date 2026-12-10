"""模拟 Agent 业务服务，由 adx-run 在沙箱中启动。"""

from aiohttp import WSMsgType, web


async def hello(_request):
    return web.Response(text='hello from mock agent\n')


async def echo(request):
    websocket = web.WebSocketResponse()
    await websocket.prepare(request)
    async for message in websocket:
        if message.type == WSMsgType.TEXT:
            await websocket.send_str(message.data)
        elif message.type == WSMsgType.BINARY:
            await websocket.send_bytes(message.data)
    return websocket


if __name__ == '__main__':
    app = web.Application()
    app.router.add_get('/hello', hello)
    app.router.add_get('/chat', echo)
    web.run_app(app, host='0.0.0.0', port=8080)
